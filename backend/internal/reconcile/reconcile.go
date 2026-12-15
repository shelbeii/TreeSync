package reconcile

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"math/bits"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

const (
	DefaultBucketCount = 16
	// HashVersion1 is the legacy canonical string-concatenation row hash (kept for mixed-version backward compatibility).
	HashVersion1 = 1
	// HashVersion2 uses schema-typed normalization (preserving text strings like "1.10" vs "1.1") + length-prefixed framing
	// (eliminating NULL vs "<NULL>" and delimiter collisions).
	HashVersion2 = 2
)

// CanonicalValue normalizes SQL values across MySQL / PostgreSQL / SQLite / JSON so row hashes match identically.
func CanonicalValue(v any) string {
	if v == nil {
		return "<NULL>"
	}
	switch x := v.(type) {
	case json.Number:
		return canonicalizeDecimalString(x.String())
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return fmt.Sprint(x)
		}
		if math.Trunc(x) == x && x >= -9007199254740992 && x <= 9007199254740992 {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Sprint(f)
		}
		if math.Trunc(f) == f && f >= -16777216 && f <= 16777216 {
			return strconv.FormatInt(int64(f), 10)
		}
		return strconv.FormatFloat(f, 'f', -1, 32)
	case int:
		return strconv.Itoa(x)
	case int8:
		return strconv.FormatInt(int64(x), 10)
	case int16:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint:
		return strconv.FormatUint(uint64(x), 10)
	case uint8:
		return strconv.FormatUint(uint64(x), 10)
	case uint16:
		return strconv.FormatUint(uint64(x), 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case bool:
		if x {
			return "1"
		}
		return "0"
	case time.Time:
		if x.Nanosecond() != 0 {
			return strings.TrimRight(x.UTC().Format("2006-01-02 15:04:05.000000"), "0")
		}
		return x.UTC().Format("2006-01-02 15:04:05")
	case []byte:
		return canonicalizeDecimalString(string(x))
	case string:
		return canonicalizeDecimalString(x)
	default:
		return fmt.Sprint(x)
	}
}

// canonicalizeDecimalString normalizes pure SQL decimal strings containing a decimal point
// (e.g., MySQL DECIMAL "100.50" -> "100.5", "100.00" -> "100", "-0.00" -> "0") so cross-DB
// MySQL/MariaDB/PostgreSQL/SQLite Merkle hashes match identically without ever altering
// integer-like IDs ("00123"), semver strings ("1.2.3"), or leading-zero codes ("001.50").
func canonicalizeDecimalString(s string) string {
	dot := strings.IndexByte(s, '.')
	if dot < 0 || len(s) < 3 {
		return s
	}
	start := 0
	if s[0] == '-' {
		start = 1
	}
	intPart := s[start:dot]
	fracPart := s[dot+1:]
	if len(intPart) == 0 || len(fracPart) == 0 {
		return s
	}
	// Preserve leading-zero code strings such as "001.50" verbatim.
	if len(intPart) > 1 && intPart[0] == '0' {
		return s
	}
	for i := 0; i < len(intPart); i++ {
		if intPart[i] < '0' || intPart[i] > '9' {
			return s
		}
	}
	for i := 0; i < len(fracPart); i++ {
		if fracPart[i] < '0' || fracPart[i] > '9' {
			return s
		}
	}
	trimmedFrac := strings.TrimRight(fracPart, "0")
	var out string
	if trimmedFrac == "" {
		out = s[:dot]
	} else {
		out = s[:dot+1] + trimmedFrac
	}
	if out == "-0" {
		return "0"
	}
	return out
}

// ExtractPKValue builds the canonical single or composite primary key string for a row.
func ExtractPKValue(row map[string]any, pkSpec string) string {
	pkCols, err := storage.ParsePrimaryKeys(pkSpec)
	if err != nil {
		pkCols = []string{strings.TrimSpace(pkSpec)}
	}
	return storage.FormatRowPK(row, pkCols)
}

// ColumnTypeMap introspects database-neutral LogicalTypes for tableName (indexed by both exact and lowercase name).
// Returns nil gracefully when the adapter does not support schema introspection.
func ColumnTypeMap(ctx context.Context, db storage.DBAdapter, tableName string) map[string]storage.LogicalType {
	if db == nil || tableName == "" {
		return nil
	}
	insp, ok := db.(storage.SchemaIntrospectAdapter)
	if !ok {
		return nil
	}
	sc, err := insp.GetTableSchema(ctx, tableName)
	if err != nil || sc == nil || len(sc.Columns) == 0 {
		return nil
	}
	out := make(map[string]storage.LogicalType, len(sc.Columns)*2)
	for _, col := range sc.Columns {
		out[col.Name] = col.LogicalType
		out[strings.ToLower(col.Name)] = col.LogicalType
	}
	return out
}

func lookupLogicalType(colTypes map[string]storage.LogicalType, col string) storage.LogicalType {
	if len(colTypes) == 0 {
		return ""
	}
	if lt, ok := colTypes[col]; ok {
		return lt
	}
	return colTypes[strings.ToLower(col)]
}

// CanonicalValueV2 normalizes a SQL column value using its database LogicalType so:
//   - NULL receives an isolated 'N' tag (never colliding with string "<NULL>")
//   - Numeric columns (DECIMAL/FLOAT/INT/BIGINT) normalize equivalent decimals ("100.50" == "100.5", "-0.00" == "0")
//   - Text/string columns preserve exact characters verbatim ("1.10" != "1.1")!
func CanonicalValueV2(v any, logicalType storage.LogicalType) (byte, string) {
	if v == nil {
		return 'N', ""
	}
	isNumericCol := logicalType == storage.LogicalDecimal ||
		logicalType == storage.LogicalFloat ||
		logicalType == storage.LogicalInt ||
		logicalType == storage.LogicalBigInt
	isBoolCol := logicalType == storage.LogicalBool

	if isBoolCol {
		switch x := v.(type) {
		case bool:
			if x {
				return 'B', "1"
			}
			return 'B', "0"
		case int64:
			if x != 0 {
				return 'B', "1"
			}
			return 'B', "0"
		case int:
			if x != 0 {
				return 'B', "1"
			}
			return 'B', "0"
		case uint64:
			if x != 0 {
				return 'B', "1"
			}
			return 'B', "0"
		case []byte:
			s := strings.ToLower(strings.TrimSpace(string(x)))
			if s == "1" || s == "true" || s == "t" {
				return 'B', "1"
			}
			if s == "0" || s == "false" || s == "f" {
				return 'B', "0"
			}
		case string:
			s := strings.ToLower(strings.TrimSpace(x))
			if s == "1" || s == "true" || s == "t" {
				return 'B', "1"
			}
			if s == "0" || s == "false" || s == "f" {
				return 'B', "0"
			}
		}
	}

	switch x := v.(type) {
	case bool:
		if x {
			return 'B', "1"
		}
		return 'B', "0"
	case time.Time:
		if x.Nanosecond() != 0 {
			return 'T', strings.TrimRight(x.UTC().Format("2006-01-02 15:04:05.000000"), "0")
		}
		return 'T', x.UTC().Format("2006-01-02 15:04:05")
	case json.Number:
		if logicalType == storage.LogicalString || logicalType == storage.LogicalText {
			return 'S', x.String()
		}
		return 'D', canonicalizeNumericText(x.String())
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 'D', fmt.Sprint(x)
		}
		if math.Trunc(x) == x && x >= -9007199254740992 && x <= 9007199254740992 {
			return 'D', strconv.FormatInt(int64(x), 10)
		}
		return 'D', canonicalizeNumericText(strconv.FormatFloat(x, 'f', -1, 64))
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 'D', fmt.Sprint(f)
		}
		if math.Trunc(f) == f && f >= -16777216 && f <= 16777216 {
			return 'D', strconv.FormatInt(int64(f), 10)
		}
		return 'D', canonicalizeNumericText(strconv.FormatFloat(f, 'f', -1, 32))
	case int:
		return 'D', strconv.Itoa(x)
	case int8:
		return 'D', strconv.FormatInt(int64(x), 10)
	case int16:
		return 'D', strconv.FormatInt(int64(x), 10)
	case int32:
		return 'D', strconv.FormatInt(int64(x), 10)
	case int64:
		return 'D', strconv.FormatInt(x, 10)
	case uint:
		return 'D', strconv.FormatUint(uint64(x), 10)
	case uint8:
		return 'D', strconv.FormatUint(uint64(x), 10)
	case uint16:
		return 'D', strconv.FormatUint(uint64(x), 10)
	case uint32:
		return 'D', strconv.FormatUint(uint64(x), 10)
	case uint64:
		return 'D', strconv.FormatUint(x, 10)
	case []byte:
		s := string(x)
		if isNumericCol {
			return 'D', canonicalizeNumericText(s)
		}
		if logicalType == storage.LogicalDateTime || logicalType == storage.LogicalDate {
			return 'T', s
		}
		return 'S', s
	case string:
		if isNumericCol {
			return 'D', canonicalizeNumericText(x)
		}
		if logicalType == storage.LogicalDateTime || logicalType == storage.LogicalDate {
			return 'T', x
		}
		return 'S', x
	default:
		return 'S', fmt.Sprint(x)
	}
}

func canonicalizeNumericText(s string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return trimmed
	}
	if strings.ContainsRune(trimmed, '.') {
		return canonicalizeDecimalString(trimmed)
	}
	if trimmed == "-0" {
		return "0"
	}
	return trimmed
}

// HashProjectedRowV2 computes a collision-free SHA-256 row digest using typed canonicalization
// and explicit byte-length framing per column name and value.
func HashProjectedRowV2(projected map[string]any, colTypes map[string]storage.LogicalType) string {
	keys := make([]string, 0, len(projected))
	for k := range projected {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var sb strings.Builder
	sb.WriteString("v2;")
	for _, k := range keys {
		tag, val := CanonicalValueV2(projected[k], lookupLogicalType(colTypes, k))
		sb.WriteString(strconv.Itoa(len(k)))
		sb.WriteByte(':')
		sb.WriteString(k)
		sb.WriteByte('=')
		sb.WriteByte(tag)
		sb.WriteByte(':')
		sb.WriteString(strconv.Itoa(len(val)))
		sb.WriteByte(':')
		sb.WriteString(val)
		sb.WriteByte(';')
	}
	sum := sha256.Sum256([]byte(sb.String()))
	return hex.EncodeToString(sum[:])
}

// HashProjectedRowVersioned dispatches to HashVersion2 (typed + length-prefixed) or legacy HashVersion1.
func HashProjectedRowVersioned(projected map[string]any, hashVersion int, colTypes map[string]storage.LogicalType) string {
	if hashVersion >= HashVersion2 {
		return HashProjectedRowV2(projected, colTypes)
	}
	return HashProjectedRow(projected)
}

// HashRow computes a deterministic SHA-256 digest of a projected row's columns in sorted key order.
func HashRow(rule *rules.SyncRule, row map[string]any) string {
	return HashProjectedRow(rule.ProjectColumns(row))
}

// HashProjectedRow computes a deterministic SHA-256 digest of an already-projected row map
// (eliminates redundant rule.ProjectColumns calls during streaming Merkle reconciliation).
func HashProjectedRow(projected map[string]any) string {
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

// multisetBucketAcc is a 256-bit order-independent commutative modular-sum multiset hash accumulator
// (additions mod 2^256). Enables true O(1)-RAM (~512B total) streaming Phase 1 Merkle bucket digests
// that match Phase 2 digests bit-for-bit across any MySQL/PostgreSQL/SQLite row collation order!
type multisetBucketAcc struct {
	limbs [4]uint64
}

func (a *multisetBucketAcc) Add(pkVal, rowHash string) {
	h := sha256.New()
	_, _ = h.Write([]byte(pkVal))
	_, _ = h.Write([]byte{':'})
	_, _ = h.Write([]byte(rowHash))
	var digest [32]byte
	h.Sum(digest[:0])

	var c uint64
	a.limbs[0], c = bits.Add64(a.limbs[0], binary.LittleEndian.Uint64(digest[0:8]), 0)
	a.limbs[1], c = bits.Add64(a.limbs[1], binary.LittleEndian.Uint64(digest[8:16]), c)
	a.limbs[2], c = bits.Add64(a.limbs[2], binary.LittleEndian.Uint64(digest[16:24]), c)
	a.limbs[3], _ = bits.Add64(a.limbs[3], binary.LittleEndian.Uint64(digest[24:32]), c)
}

func (a *multisetBucketAcc) FinalizeHex(rowCount int) string {
	var buf [40]byte
	binary.LittleEndian.PutUint64(buf[0:8], a.limbs[0])
	binary.LittleEndian.PutUint64(buf[8:16], a.limbs[1])
	binary.LittleEndian.PutUint64(buf[16:24], a.limbs[2])
	binary.LittleEndian.PutUint64(buf[24:32], a.limbs[3])
	binary.LittleEndian.PutUint64(buf[32:40], uint64(rowCount))
	sum := sha256.Sum256(buf[:])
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

// BatchOwnerResolver resolves pk -> ownerNodeID for a batch of business rows (supporting AUTO_ORIGIN sidecar,
// LOOKUP dimension tables, and Node.BizCodes without modifying business schemas).
type BatchOwnerResolver func(ctx context.Context, rows []map[string]any, pkVals []string) map[string]string

// ComputeScopedBuckets queries all matching rows belonging to scopeNodeID's visibility set,
// groups them into 16 deterministic Merkle buckets, and returns bucket digests (and row map ONLY when includeRowHashes is true).
func ComputeScopedBuckets(
	ctx context.Context,
	db storage.DBAdapter,
	topo *topology.Topology,
	rule *rules.SyncRule,
	scopeNodeID string,
	includeRowHashes bool,
) ([]model.AuditBucket, map[string]map[string]any, error) {
	return ComputeScopedBucketsWithResolver(ctx, db, topo, rule, scopeNodeID, includeRowHashes, nil, nil)
}

// ComputeScopedBucketsFiltered supports Two-Phase Merkle Reconciliation:
//   - Phase 1 (includeRowHashes=false, filterBuckets=nil): streams rows, computes 16 bucket SHA-256 digests
//     WITHOUT retaining full row maps in RAM (zero OOM risk on wide tables; <2KB wire response).
//   - Phase 2 (includeRowHashes=true, filterBuckets={divergent bucket IDs}): retains row hashes & projected rows
//     ONLY for the divergent buckets, cutting memory and network traffic by up to 16x!
func ComputeScopedBucketsFiltered(
	ctx context.Context,
	db storage.DBAdapter,
	topo *topology.Topology,
	rule *rules.SyncRule,
	scopeNodeID string,
	includeRowHashes bool,
	filterBuckets map[int]bool,
) ([]model.AuditBucket, map[string]map[string]any, error) {
	return ComputeScopedBucketsWithResolver(ctx, db, topo, rule, scopeNodeID, includeRowHashes, filterBuckets, nil)
}

// ComputeScopedBucketsWithResolver extends ComputeScopedBucketsFiltered with an optional BatchOwnerResolver
// so Merkle reconciliation honors sidecar AUTO_ORIGIN ownership, LOOKUP dimension tables, and Node.BizCodes.
func ComputeScopedBucketsWithResolver(
	ctx context.Context,
	db storage.DBAdapter,
	topo *topology.Topology,
	rule *rules.SyncRule,
	scopeNodeID string,
	includeRowHashes bool,
	filterBuckets map[int]bool,
	resolveOwners BatchOwnerResolver,
) ([]model.AuditBucket, map[string]map[string]any, error) {
	return ComputeScopedBucketsForNode(ctx, db, topo, rule, "", scopeNodeID, includeRowHashes, filterBuckets, resolveOwners)
}

// ComputeScopedBucketsForNode computes Merkle buckets for a specific localNodeID auditing scopeNodeID.
// When localNodeID == scopeNodeID (physical inventory of the target/scope node itself), every row matching
// rule.MatchesRow(row) is included WITHOUT hiding out-of-scope rows — exposing unauthorized ghost rows left
// behind after LOOKUP dimension-table or BizCodes ownership changes as ExtraOnTarget!
// When localNodeID != scopeNodeID (ancestor superset computing what scopeNodeID SHOULD hold), rows are strictly
// filtered by scope[scopeNodeID].
func ComputeScopedBucketsForNode(
	ctx context.Context,
	db storage.DBAdapter,
	topo *topology.Topology,
	rule *rules.SyncRule,
	localNodeID string,
	scopeNodeID string,
	includeRowHashes bool,
	filterBuckets map[int]bool,
	resolveOwners BatchOwnerResolver,
) ([]model.AuditBucket, map[string]map[string]any, error) {
	return ComputeScopedBucketsForNodeVersioned(ctx, db, topo, rule, localNodeID, scopeNodeID, includeRowHashes, filterBuckets, resolveOwners, HashVersion1)
}

// ComputeScopedBucketsForNodeVersioned computes Merkle buckets using the requested hashVersion (HashVersion1 or HashVersion2).
func ComputeScopedBucketsForNodeVersioned(
	ctx context.Context,
	db storage.DBAdapter,
	topo *topology.Topology,
	rule *rules.SyncRule,
	localNodeID string,
	scopeNodeID string,
	includeRowHashes bool,
	filterBuckets map[int]bool,
	resolveOwners BatchOwnerResolver,
	hashVersion int,
	consistent ...bool,
) ([]model.AuditBucket, map[string]map[string]any, error) {
	return computeScopedBuckets(ctx, db, topo, rule, localNodeID, scopeNodeID, includeRowHashes, filterBuckets,
		resolveOwners, hashVersion, len(consistent) > 0 && consistent[0], nil)
}

// StreamScopedAuditRows visits rows from the requested buckets and computes all
// bucket digests from that same read view. The caller owns the row visitor's storage.
func StreamScopedAuditRows(ctx context.Context, db storage.DBAdapter, topo *topology.Topology, rule *rules.SyncRule,
	localNodeID, scopeNodeID string, hashVersion int, selected map[int]bool,
	visit func(pk, hash string, row map[string]any) error,
) ([]model.AuditBucket, error) {
	buckets, _, err := computeScopedBuckets(ctx, db, topo, rule, localNodeID, scopeNodeID, false, nil, nil, hashVersion, true,
		func(bucket int, pk, hash string, row map[string]any) error {
			if selected[bucket] {
				return visit(pk, hash, row)
			}
			return nil
		})
	return buckets, err
}

func computeScopedBuckets(ctx context.Context, db storage.DBAdapter, topo *topology.Topology, rule *rules.SyncRule,
	localNodeID, scopeNodeID string, includeRowHashes bool, filterBuckets map[int]bool, resolveOwners BatchOwnerResolver,
	hashVersion int, consistent bool, visit func(int, string, string, map[string]any) error,
) ([]model.AuditBucket, map[string]map[string]any, error) {
	if hashVersion <= 0 {
		hashVersion = HashVersion1
	}
	var colTypes map[string]storage.LogicalType
	if hashVersion >= HashVersion2 {
		colTypes = ColumnTypeMap(ctx, db, rule.TableName)
	}
	readRows := db.QueryRows
	var snapshot *storage.AuditSnapshot
	pageSize := 500
	if consistent {
		open := storage.OpenAuditSnapshot
		if visit != nil {
			open = storage.OpenOnlineSnapshot
			pageSize = 200
		}
		var err error
		snapshot, err = open(ctx, db, rule)
		if err != nil {
			return nil, nil, err
		}
		defer snapshot.Close()
		readRows = func(ctx context.Context, table, pk, after string, limit int) ([]map[string]any, error) {
			return snapshot.ReadPage(ctx, table, after, limit)
		}
	}
	isTargetPhysicalScan := localNodeID != "" && localNodeID == scopeNodeID
	buckets := make([]model.AuditBucket, DefaultBucketCount)
	var accs [DefaultBucketCount]multisetBucketAcc
	for i := 0; i < DefaultBucketCount; i++ {
		buckets[i] = model.AuditBucket{
			BucketID: i,
		}
		// True O(1) RAM Phase 1: ONLY allocate RowHash map when Phase 2 explicitly requests row-level hashes!
		if includeRowHashes && (len(filterBuckets) == 0 || filterBuckets[i]) {
			buckets[i].RowHash = make(map[string]string)
		}
	}
	var rowByPK map[string]map[string]any
	if includeRowHashes {
		rowByPK = make(map[string]map[string]any)
	}

	// Hoist primary-key column parsing ONCE outside the full-table scan loop!
	pkCols, _ := storage.ParsePrimaryKeys(rule.PrimaryKey)

	afterPK := ""
	for {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		rows, err := readRows(ctx, rule.TableName, rule.PrimaryKey, afterPK, pageSize)
		if err != nil {
			return nil, nil, err
		}
		if len(rows) == 0 {
			break
		}

		candRows := make([]map[string]any, 0, len(rows))
		candPKs := make([]string, 0, len(rows))
		candBuckets := make([]int, 0, len(rows))
		for _, row := range rows {
			pkVal := storage.FormatRowPK(row, pkCols)
			afterPK = pkVal
			b := BucketOf(pkVal, DefaultBucketCount)
			if len(filterBuckets) > 0 && !filterBuckets[b] {
				continue
			}
			if !rule.MatchesRow(row) {
				continue
			}
			candRows = append(candRows, row)
			candPKs = append(candPKs, pkVal)
			candBuckets = append(candBuckets, b)
		}

		var ownersByPK map[string]string
		if !isTargetPhysicalScan && len(candRows) > 0 && rule.ScopeType == rules.ScopeSubtreeRouted {
			if snapshot != nil {
				ownersByPK, err = snapshot.ResolveOwners(ctx, rule, topo, localNodeID, candRows, candPKs)
				if err != nil {
					return nil, nil, err
				}
			} else if resolveOwners != nil {
				ownersByPK = resolveOwners(ctx, candRows, candPKs)
			}
		}

		for i, row := range candRows {
			pkVal := candPKs[i]
			b := candBuckets[i]
			if !isTargetPhysicalScan {
				owner := ""
				if rule.ScopeType == rules.ScopeSubtreeRouted {
					if ownersByPK != nil {
						owner = ownersByPK[pkVal]
					} else {
						owner = rule.ResolveOwnerNodeWithTopo(row, topo)
					}
				}
				if !rule.IsNodeInRawScope(topo, scopeNodeID, owner) {
					continue
				}
			}
			projected := rule.ProjectColumns(row)
			rh := HashProjectedRowVersioned(projected, hashVersion, colTypes)
			buckets[b].RowCount++
			accs[b].Add(pkVal, rh)
			if includeRowHashes {
				buckets[b].RowHash[pkVal] = rh
				rowByPK[pkVal] = projected
			}
			if visit != nil {
				if err := visit(b, pkVal, rh, projected); err != nil {
					return nil, nil, err
				}
			}
		}
		if len(rows) < pageSize {
			break
		}
	}

	// Finalize deterministic O(1) order-independent bucket root hashes (zero PK sorting, zero strings.Builder!)
	for i := range buckets {
		if len(filterBuckets) > 0 && !filterBuckets[i] {
			buckets[i].RowHash = nil
			continue
		}
		buckets[i].Hash = accs[i].FinalizeHex(buckets[i].RowCount)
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

	targetByID := make(map[int]model.AuditBucket, len(targetBuckets))
	for _, tb := range targetBuckets {
		targetByID[tb.BucketID] = tb
	}

	for i := range sourceBuckets {
		sb := sourceBuckets[i]
		tb := targetByID[sb.BucketID]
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
	return FetchScopedSnapshotPageWithResolver(ctx, db, topo, rule, targetNodeID, afterPK, limit, nil)
}

// FetchScopedSnapshotPageWithResolver fetches a keyset-paginated scoped snapshot page while honoring
// AUTO_ORIGIN sidecar ownership, LOOKUP dimension tables, and Node.BizCodes, and attaches resolved RowOwners
// so bootstrap targets preserve exact per-row ownership in _sync_row_meta.
func FetchScopedSnapshotPageWithResolver(
	ctx context.Context,
	db storage.DBAdapter,
	topo *topology.Topology,
	rule *rules.SyncRule,
	targetNodeID string,
	afterPK string,
	limit int,
	resolveOwners BatchOwnerResolver,
) (*model.SnapshotPage, error) {
	var resolve scopedSnapshotOwners
	if resolveOwners != nil {
		resolve = func(ctx context.Context, rows []map[string]any, keys []string) (map[string]string, error) {
			return resolveOwners(ctx, rows, keys), nil
		}
	}
	return fetchScopedSnapshotPage(ctx, db.QueryRows, topo, rule, targetNodeID, afterPK, limit, 0, resolve)
}

type scopedSnapshotOwners func(context.Context, []map[string]any, []string) (map[string]string, error)

// ReadScopedSnapshotPage reads both rows and their synchronization metadata from
// the same open view.
func ReadScopedSnapshotPage(ctx context.Context, view *storage.AuditSnapshot, topo *topology.Topology, rule *rules.SyncRule, source, target, afterPK string, limit int) (*model.SnapshotPage, error) {
	read := func(ctx context.Context, table, _, after string, limit int) ([]map[string]any, error) {
		return view.ReadPage(ctx, table, after, limit)
	}
	resolve := func(ctx context.Context, rows []map[string]any, keys []string) (map[string]string, error) {
		return view.ResolveOwners(ctx, rule, topo, source, rows, keys)
	}
	// Return a cursor even for a sparse scope instead of scanning an entire
	// table while a peer waits for one HTTP response.
	page, err := fetchScopedSnapshotPage(ctx, read, topo, rule, target, afterPK, limit, 8, resolve)
	if err != nil {
		return nil, err
	}
	keys := make([]string, len(page.Rows))
	for i, row := range page.Rows {
		keys[i] = ExtractPKValue(row, rule.PrimaryKey)
	}
	page.RowVersions, err = view.ReadRowVersions(ctx, rule.TableName, keys)
	if err != nil {
		return nil, err
	}
	for i, key := range keys {
		for col := range page.RowVersions[key].ColStamps {
			if _, shared := page.Rows[i][col]; !shared {
				delete(page.RowVersions[key].ColStamps, col)
			}
		}
	}
	return page, nil
}

func fetchScopedSnapshotPage(
	ctx context.Context, read func(context.Context, string, string, string, int) ([]map[string]any, error),
	topo *topology.Topology, rule *rules.SyncRule, targetNodeID, afterPK string, limit, maxRawPages int, resolveOwners scopedSnapshotOwners,
) (*model.SnapshotPage, error) {
	if limit <= 0 {
		limit = 200
	}
	matched := make([]map[string]any, 0, limit)
	var rowOwners map[string]string
	if rule.ScopeType == rules.ScopeSubtreeRouted {
		rowOwners = make(map[string]string)
	}
	cursor := afterPK
	hasMore := false

	for scanned := 0; len(matched) < limit && (maxRawPages == 0 || scanned < maxRawPages); scanned++ {
		rawRows, err := read(ctx, rule.TableName, rule.PrimaryKey, cursor, limit)
		if err != nil {
			return nil, err
		}
		if len(rawRows) == 0 {
			hasMore = false
			break
		}

		candRows := make([]map[string]any, 0, len(rawRows))
		candPKs := make([]string, 0, len(rawRows))
		for _, row := range rawRows {
			pkVal := ExtractPKValue(row, rule.PrimaryKey)
			candPKs = append(candPKs, pkVal)
			candRows = append(candRows, row)
		}
		var ownersByPK map[string]string
		if rule.ScopeType == rules.ScopeSubtreeRouted && resolveOwners != nil {
			ownersByPK, err = resolveOwners(ctx, candRows, candPKs)
			if err != nil {
				return nil, err
			}
		}

		stoppedEarly := false
		for i, row := range candRows {
			pkVal := candPKs[i]
			cursor = pkVal
			if !rule.MatchesRow(row) {
				continue
			}
			owner := ""
			if rule.ScopeType == rules.ScopeSubtreeRouted {
				if ownersByPK != nil {
					owner = ownersByPK[pkVal]
				} else {
					owner = rule.ResolveOwnerNodeWithTopo(row, topo)
				}
			}
			scope := rule.ComputeTargetScope(topo, owner)
			if !scope[targetNodeID] {
				continue
			}
			matched = append(matched, rule.ProjectColumns(row))
			if rowOwners != nil && owner != "" {
				rowOwners[pkVal] = owner
			}
			if len(matched) >= limit {
				if i < len(candRows)-1 {
					stoppedEarly = true
				}
				break
			}
		}
		if !stoppedEarly && len(rawRows) < limit {
			hasMore = false
			break
		}
		hasMore = true
	}

	if len(rowOwners) == 0 {
		rowOwners = nil
	}
	return &model.SnapshotPage{
		TableName: rule.TableName,
		PKColumn:  rule.PrimaryKey,
		Rows:      matched,
		RowOwners: rowOwners,
		NextPK:    cursor,
		HasMore:   hasMore,
	}, nil
}
