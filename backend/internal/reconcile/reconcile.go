package reconcile

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

const DefaultBucketCount = 16

// CanonicalValue normalizes SQL values across MySQL / SQLite / JSON float64 so row hashes match identically.
func CanonicalValue(v any) string {
	if v == nil {
		return "<NULL>"
	}
	switch x := v.(type) {
	case float64:
		if math.Trunc(x) == x {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case float32:
		f := float64(x)
		if math.Trunc(f) == f {
			return strconv.FormatInt(int64(f), 10)
		}
		return strconv.FormatFloat(f, 'f', -1, 32)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case bool:
		if x {
			return "1"
		}
		return "0"
	case []byte:
		return string(x)
	case string:
		return x
	default:
		return fmt.Sprint(x)
	}
}

// HashRow computes a deterministic SHA-256 digest of a projected row's columns in sorted key order.
func HashRow(rule *rules.SyncRule, row map[string]any) string {
	projected := rule.ProjectColumns(row)
	keys := make([]string, 0, len(projected))
	for k := range projected {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var sb strings.Builder
	for _, k := range keys {
		sb.WriteString(k)
		sb.WriteByte('=')
		sb.WriteString(CanonicalValue(projected[k]))
		sb.WriteByte('|')
	}
	sum := sha256.Sum256([]byte(sb.String()))
	return hex.EncodeToString(sum[:])
}

// BucketOf maps a PK value deterministically into [0, bucketCount).
func BucketOf(pkVal string, bucketCount int) int {
	if bucketCount <= 0 {
		bucketCount = DefaultBucketCount
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(pkVal))
	return int(h.Sum32() % uint32(bucketCount))
}

// ComputeScopedBuckets queries all matching rows belonging to scopeNodeID's visibility set,
// groups them into 16 deterministic Merkle buckets, and returns both bucket digests and row map.
func ComputeScopedBuckets(
	ctx context.Context,
	db storage.DBAdapter,
	topo *topology.Topology,
	rule *rules.SyncRule,
	scopeNodeID string,
	includeRowHashes bool,
) ([]model.AuditBucket, map[string]map[string]any, error) {
	buckets := make([]model.AuditBucket, DefaultBucketCount)
	for i := 0; i < DefaultBucketCount; i++ {
		buckets[i] = model.AuditBucket{
			BucketID: i,
			RowHash:  make(map[string]string),
		}
	}
	rowByPK := make(map[string]map[string]any)

	afterPK := ""
	for {
		rows, err := db.QueryRows(ctx, rule.TableName, rule.PrimaryKey, afterPK, 500)
		if err != nil {
			return nil, nil, err
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			pkVal := CanonicalValue(row[rule.PrimaryKey])
			afterPK = pkVal
			if !rule.MatchesRow(row) {
				continue
			}
			owner := rule.ResolveOwnerNode(row)
			scope := rule.ComputeTargetScope(topo, owner)
			if !scope[scopeNodeID] {
				continue
			}
			projected := rule.ProjectColumns(row)
			rh := HashRow(rule, projected)
			b := BucketOf(pkVal, DefaultBucketCount)
			buckets[b].RowCount++
			buckets[b].RowHash[pkVal] = rh
			rowByPK[pkVal] = projected
		}
		if len(rows) < 500 {
			break
		}
	}

	// Finalize deterministic bucket root hashes
	for i := range buckets {
		pks := make([]string, 0, len(buckets[i].RowHash))
		for pk := range buckets[i].RowHash {
			pks = append(pks, pk)
		}
		sort.Strings(pks)
		var sb strings.Builder
		for _, pk := range pks {
			sb.WriteString(pk)
			sb.WriteByte(':')
			sb.WriteString(buckets[i].RowHash[pk])
			sb.WriteByte('\n')
		}
		sum := sha256.Sum256([]byte(sb.String()))
		buckets[i].Hash = hex.EncodeToString(sum[:])
		if !includeRowHashes {
			buckets[i].RowHash = nil
		}
	}

	return buckets, rowByPK, nil
}

// CompareBuckets compares source's view of targetNodeID's scope against target's actual buckets & rows.
func CompareBuckets(
	sourceNodeID, targetNodeID, tableName string,
	sourceBuckets []model.AuditBucket, sourceRows map[string]map[string]any,
	targetBuckets []model.AuditBucket, targetRows map[string]map[string]any,
) *model.AuditReport {
	report := &model.AuditReport{
		SourceNodeID:    sourceNodeID,
		TargetNodeID:    targetNodeID,
		TableName:       tableName,
		CheckedAt:       time.Now(),
		Consistent:      true,
		MissingOnTarget: []model.AuditRowDiff{},
		ExtraOnTarget:   []model.AuditRowDiff{},
		MismatchedRows:  []model.AuditRowDiff{},
		Buckets:         make([]model.AuditBucket, len(sourceBuckets)),
	}

	for i := range sourceBuckets {
		sb := sourceBuckets[i]
		tb := targetBuckets[i]
		report.SourceRowCount += sb.RowCount
		report.TargetRowCount += tb.RowCount
		isDiv := sb.Hash != tb.Hash || sb.RowCount != tb.RowCount
		report.Buckets[i] = model.AuditBucket{
			BucketID:  sb.BucketID,
			RowCount:  sb.RowCount,
			Hash:      sb.Hash,
			Divergent: isDiv,
		}
		if !isDiv {
			report.MatchedCount += sb.RowCount
			continue
		}
		report.Consistent = false

		// Inspect row-level diffs only inside divergent buckets
		for pk, sh := range sb.RowHash {
			th, ok := tb.RowHash[pk]
			if !ok {
				report.MissingOnTarget = append(report.MissingOnTarget, model.AuditRowDiff{
					PKValue:    pk,
					SourceHash: sh,
					SourceRow:  sourceRows[pk],
				})
			} else if sh != th {
				report.MismatchedRows = append(report.MismatchedRows, model.AuditRowDiff{
					PKValue:    pk,
					SourceHash: sh,
					TargetHash: th,
					SourceRow:  sourceRows[pk],
					TargetRow:  targetRows[pk],
				})
			} else {
				report.MatchedCount++
			}
		}
		for pk, th := range tb.RowHash {
			if _, ok := sb.RowHash[pk]; !ok {
				report.ExtraOnTarget = append(report.ExtraOnTarget, model.AuditRowDiff{
					PKValue:    pk,
					TargetHash: th,
					TargetRow:  targetRows[pk],
				})
			}
		}
	}

	sort.Slice(report.MissingOnTarget, func(i, j int) bool { return report.MissingOnTarget[i].PKValue < report.MissingOnTarget[j].PKValue })
	sort.Slice(report.ExtraOnTarget, func(i, j int) bool { return report.ExtraOnTarget[i].PKValue < report.ExtraOnTarget[j].PKValue })
	sort.Slice(report.MismatchedRows, func(i, j int) bool { return report.MismatchedRows[i].PKValue < report.MismatchedRows[j].PKValue })
	return report
}

// FetchScopedSnapshotPage fetches a keyset-paginated batch of rows belonging to targetNodeID's scope.
func FetchScopedSnapshotPage(
	ctx context.Context,
	db storage.DBAdapter,
	topo *topology.Topology,
	rule *rules.SyncRule,
	targetNodeID string,
	afterPK string,
	limit int,
) (*model.SnapshotPage, error) {
	if limit <= 0 {
		limit = 200
	}
	matched := make([]map[string]any, 0, limit)
	cursor := afterPK
	hasMore := false

	for len(matched) < limit {
		rawRows, err := db.QueryRows(ctx, rule.TableName, rule.PrimaryKey, cursor, limit)
		if err != nil {
			return nil, err
		}
		if len(rawRows) == 0 {
			hasMore = false
			break
		}
		for _, row := range rawRows {
			pkVal := CanonicalValue(row[rule.PrimaryKey])
			cursor = pkVal
			if !rule.MatchesRow(row) {
				continue
			}
			owner := rule.ResolveOwnerNode(row)
			scope := rule.ComputeTargetScope(topo, owner)
			if !scope[targetNodeID] {
				continue
			}
			matched = append(matched, rule.ProjectColumns(row))
			if len(matched) >= limit {
				break
			}
		}
		if len(rawRows) < limit {
			hasMore = false
			break
		}
		hasMore = true
	}

	return &model.SnapshotPage{
		TableName: rule.TableName,
		PKColumn:  rule.PrimaryKey,
		Rows:      matched,
		NextPK:    cursor,
		HasMore:   hasMore,
	}, nil
}
