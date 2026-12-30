package server

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

// ComputeEdgeAuditBucketsLocal computes 16-bucket Merkle v2 digests on the local node for one side
// of a graph SyncEdge.
func (a *NodeAgent) ComputeEdgeAuditBucketsLocal(
	ctx context.Context,
	edgeID, role, sourceTable string,
	includeRowHashes bool,
	bucketFilter map[int]bool,
	hashVersion int,
) ([]model.AuditBucket, map[string]map[string]any, error) {
	b, rows, _, _, err := a.ComputeEdgeAuditBucketsLocalDetailed(ctx, edgeID, role, sourceTable, includeRowHashes, bucketFilter, hashVersion, nil)
	return b, rows, err
}

// ComputeEdgeAuditBucketsLocalDetailed computes 16-bucket Merkle v2 digests on the local node for one side
// of a graph SyncEdge, returning the introspected PK spec and projected column list so wildcard rules
// (PrimaryKey == "") and IGNORE_EXTRA_COLS target tables reconcile with 100% accuracy.
func (a *NodeAgent) ComputeEdgeAuditBucketsLocalDetailed(
	ctx context.Context,
	edgeID, role, sourceTable string,
	includeRowHashes bool,
	bucketFilter map[int]bool,
	hashVersion int,
	expectedCols []string,
) ([]model.AuditBucket, map[string]map[string]any, string, []string, error) {
	cfg := a.Engine.Config()
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		return nil, nil, "", nil, fmt.Errorf("node %s is not in graph mode", a.Engine.NodeID())
	}
	edge, ok := cfg.Graph.GetEdge(edgeID)
	if !ok || edge == nil {
		return nil, nil, "", nil, fmt.Errorf("edge %q not found", edgeID)
	}
	effRules := rules.ResolveEffectiveEdgeRules(edge, cfg.RuleTemplates, cfg.EdgeBindings)
	edgeRule, ok := rules.MatchEdgeTableRule(effRules, sourceTable)
	if !ok || edgeRule == nil {
		return nil, nil, "", nil, fmt.Errorf("no matching rule for source table %q on edge %q", sourceTable, edgeID)
	}
	if hashVersion <= 0 {
		hashVersion = reconcile.HashVersion2
	}

	buckets := make([]model.AuditBucket, reconcile.DefaultBucketCount)
	acc := make([][4]uint64, reconcile.DefaultBucketCount)
	for i := range buckets {
		buckets[i].BucketID = i
		if includeRowHashes && (bucketFilter == nil || bucketFilter[i]) {
			buckets[i].RowHash = make(map[string]string)
		}
	}
	var rawRows map[string]map[string]any
	var rawRowBudgetBytes int64
	var estimatedRawBytes int64
	if includeRowHashes {
		rawRows = make(map[string]map[string]any)
		rawRowBudgetBytes = a.maxBodyBytes()
		if rawRowBudgetBytes <= 0 {
			rawRowBudgetBytes = transport.DefaultMaxBodyBytes
		}
	}

	targetTable := edgeRule.EffectiveTargetTable(sourceTable)
	readTable := sourceTable
	if role == "target" {
		readTable = targetTable
	}

	// Introspect PK on the ACTUAL table being read on this node (fixing wildcard PK != "id" and renamed target tables!)
	var readPK, targetPK string
	if role == "target" {
		targetPK = edgeRule.EffectiveTargetPKFor("")
		if targetPK == "" {
			if intro, has := a.Engine.DB().(storage.SchemaIntrospectAdapter); has {
				if pks, err := intro.GetTablePrimaryKeys(ctx, readTable); err == nil && len(pks) > 0 {
					targetPK = strings.Join(pks, ",")
				}
			}
			if targetPK == "" {
				targetPK = "id"
			}
		}
		readPK = targetPK
	} else {
		readPK = strings.TrimSpace(edgeRule.PrimaryKey)
		if readPK == "" {
			if intro, has := a.Engine.DB().(storage.SchemaIntrospectAdapter); has {
				if pks, err := intro.GetTablePrimaryKeys(ctx, readTable); err == nil && len(pks) > 0 {
					readPK = strings.Join(pks, ",")
				}
			}
			if readPK == "" {
				readPK = "id"
			}
		}
		targetPK = edgeRule.EffectiveTargetPKFor(readPK)
		if targetPK == "" {
			targetPK = readPK
		}
	}

	// Compute projected column set on source so target can strip extra target-only columns under IGNORE_EXTRA_COLS.
	var projectedCols []string
	if role == "source" {
		if srcCols, err := a.Engine.DB().GetTableColumns(ctx, readTable); err == nil && len(srcCols) > 0 {
			dummy := make(map[string]any, len(srcCols))
			for _, c := range srcCols {
				dummy[c] = ""
			}
			projDummy, _ := rules.ProjectAndTransformRowWithPK(edgeRule, dummy, sourceTable, edge.SourceNodeID, readPK)
			projectedCols = make([]string, 0, len(projDummy))
			for c := range projDummy {
				projectedCols = append(projectedCols, c)
			}
			sort.Strings(projectedCols)
		}
	}
	var expectedColSet map[string]bool
	if role == "target" && edgeRule.SchemaMismatchPolicy == rules.SchemaIgnoreExtraCols && len(expectedCols) > 0 {
		expectedColSet = make(map[string]bool, len(expectedCols))
		for _, c := range expectedCols {
			expectedColSet[c] = true
		}
	}

	rawColTypes := reconcile.ColumnTypeMap(ctx, a.Engine.DB(), readTable)
	colTypes := rawColTypes
	if role == "source" {
		// Build a fresh effectiveTypes map without mutating rawColTypes in-place (prevents Go map-iteration
		// corruption on chained/swapped ColumnMapping) AND override columns rewritten by string-producing
		// ColumnTransforms (MASK_*, SHA256, SOURCE_NODE_TAG, string CONST_VALUE) to LogicalString so source
		// hashes match target VARCHAR/TEXT type tags instead of permanently reporting 100% false drift!
		srcTypes := make(map[string]storage.LogicalType, len(rawColTypes)+len(edgeRule.ColumnTransforms))
		for k, v := range rawColTypes {
			srcTypes[k] = v
		}
		for _, tr := range edgeRule.ColumnTransforms {
			col := strings.TrimSpace(tr.Column)
			if col == "" {
				continue
			}
			switch tr.Type {
			case rules.TransformMaskPhone, rules.TransformMaskIDCard, rules.TransformMaskEmail,
				rules.TransformSHA256, rules.TransformSourceNodeTag:
				srcTypes[col] = storage.LogicalString
				srcTypes[strings.ToLower(col)] = storage.LogicalString
			case rules.TransformConstValue:
				if _, isStr := tr.Value.(string); isStr {
					srcTypes[col] = storage.LogicalString
					srcTypes[strings.ToLower(col)] = storage.LogicalString
				} else {
					delete(srcTypes, col)
					delete(srcTypes, strings.ToLower(col))
				}
			}
		}
		if len(edgeRule.ColumnMapping) > 0 {
			mappedTypes := make(map[string]storage.LogicalType, len(srcTypes)+len(edgeRule.ColumnMapping)*2)
			for k, v := range srcTypes {
				mappedTypes[k] = v
			}
			for srcCol, dstCol := range edgeRule.ColumnMapping {
				if dst := strings.TrimSpace(dstCol); dst != "" {
					if lt, ok := srcTypes[srcCol]; ok {
						mappedTypes[dst] = lt
						mappedTypes[strings.ToLower(dst)] = lt
					} else if lt, ok := srcTypes[strings.ToLower(srcCol)]; ok {
						mappedTypes[dst] = lt
						mappedTypes[strings.ToLower(dst)] = lt
					}
				}
			}
			colTypes = mappedTypes
		} else {
			colTypes = srcTypes
		}
	}
	// Hoist ToSyncRule & target column-projection filter ONCE outside the per-row scan loop!
	var targetFilterRule *rules.SyncRule
	var targetColProj *edgeTargetColumnProjector
	if role != "source" {
		if edge.Bidirectional && len(edgeRule.RowFilters) > 0 {
			targetFilterRule = edgeRule.ToSyncRule(readTable, targetPK)
		}
		targetColProj = newEdgeTargetColumnProjector(edgeRule, targetPK, expectedColSet)
	}
	afterPK := ""
	const pageSize = 500
	var snap *storage.AuditSnapshot
	// Use a repeatable-read snapshot when available so multi-page edge audits observe one consistent point in time.
	// Only fall back to QueryRows when the adapter explicitly reports ErrAuditSnapshotUnsupported; propagate real DB / BinlogSourceMismatch errors!
	if s, sErr := storage.OpenAuditSnapshot(ctx, a.Engine.DB(), &rules.SyncRule{TableName: readTable, PrimaryKey: readPK}); sErr == nil && s != nil {
		snap = s
		defer snap.Close()
	} else if sErr != nil && !errors.Is(sErr, storage.ErrAuditSnapshotUnsupported) {
		return nil, nil, "", nil, fmt.Errorf("open audit snapshot on %s.%s: %w", a.Engine.NodeID(), readTable, sErr)
	}
	// Pre-compute whether Phase-2 bucketFilter can skip expensive transforms/hashing for rows outside requested buckets.
	pkDependsOnTransforms := false
	if role == "source" && (targetPK != readPK || len(edgeRule.ColumnMapping) > 0 || len(edgeRule.ColumnTransforms) > 0) {
		pkDependsOnTransforms = true
	}
	for {
		var (
			page []map[string]any
			err  error
		)
		if snap != nil {
			page, err = snap.ReadPage(ctx, readTable, afterPK, pageSize)
		} else {
			page, err = a.Engine.DB().QueryRows(ctx, readTable, readPK, afterPK, pageSize)
		}
		if err != nil {
			return nil, nil, "", nil, fmt.Errorf("query %s on %s for edge audit: %w", readTable, a.Engine.NodeID(), err)
		}
		if len(page) == 0 {
			break
		}
		for _, row := range page {
			afterPK = reconcile.ExtractPKValue(row, readPK)
			if includeRowHashes && bucketFilter != nil && !pkDependsOnTransforms {
				if !bucketFilter[bucketIndexForPK(afterPK)] {
					continue
				}
			}
			var normRow map[string]any
			var pkVal string
			if role == "source" {
				if !edgeRule.MatchesRow(row) {
					continue
				}
				normRow, _ = rules.ProjectAndTransformRowWithPK(edgeRule, row, sourceTable, edge.SourceNodeID, readPK)
				pkVal = reconcile.ExtractPKValue(normRow, targetPK)
			} else {
				// On bidirectional edges, local target rows that do not match RowFilters (e.g. status = 'LOCAL_DRAFT')
				// are intentionally excluded from the edge sync contract and must not trigger false drift.
				// Use hoisted targetFilterRule (respecting ColumnMapping) with zero per-row rule allocations!
				if targetFilterRule != nil && !targetFilterRule.MatchesRow(row) {
					continue
				}
				// On target side: filter rows belonging to this edge's SOURCE_NODE_TAG if Fan-In tag is configured!
				if edgeRule.HasSourceNodeTagTransform() {
					matchedSrc := true
					for _, tr := range edgeRule.ColumnTransforms {
						if tr.Type == rules.TransformSourceNodeTag {
							colName := tr.Column
							if mapped, ok := edgeRule.ColumnMapping[colName]; ok && mapped != "" {
								colName = mapped
							}
							if fmt.Sprint(row[colName]) != edge.SourceNodeID {
								matchedSrc = false
								break
							}
						}
					}
					if !matchedSrc {
						continue
					}
				}
				normRow = targetColProj.project(row)
				pkVal = reconcile.ExtractPKValue(normRow, targetPK)
			}

			bIdx := bucketIndexForPK(pkVal)
			if includeRowHashes && bucketFilter != nil && !bucketFilter[bIdx] {
				continue
			}
			rowHashHex := reconcile.HashProjectedRowVersioned(normRow, hashVersion, colTypes)
			// Order-independent 256-bit modular-sum multiset accumulator
			sum := sha256.Sum256([]byte(pkVal + "\x00" + rowHashHex))
			for w := 0; w < 4; w++ {
				acc[bIdx][w] += binary.LittleEndian.Uint64(sum[w*8 : (w+1)*8])
			}
			buckets[bIdx].RowCount++
			if includeRowHashes && (bucketFilter == nil || bucketFilter[bIdx]) {
				buckets[bIdx].RowHash[pkVal] = rowHashHex
				rawRows[pkVal] = normRow
				// Streaming OOM guard: abort early with PayloadTooLargeError before accumulating
				// gigabytes of divergent rows in RAM only to fail json.Marshal with HTTP 413!
				estimatedRawBytes += int64(len(pkVal)*2 + len(rowHashHex) + 16)
				for colK, colV := range normRow {
					estimatedRawBytes += int64(len(colK) + 6)
					switch v := colV.(type) {
					case string:
						estimatedRawBytes += int64(len(v))
					case []byte:
						estimatedRawBytes += int64(len(v))
					default:
						estimatedRawBytes += 16
					}
				}
				if rawRowBudgetBytes > 0 && estimatedRawBytes > rawRowBudgetBytes {
					return nil, nil, "", nil, &transport.PayloadTooLargeError{MaxBytes: rawRowBudgetBytes}
				}
			}
		}
		if len(page) < pageSize {
			break
		}
	}

	for i := range buckets {
		if buckets[i].RowCount == 0 {
			buckets[i].Hash = "empty"
			continue
		}
		var digest [32]byte
		for w := 0; w < 4; w++ {
			binary.LittleEndian.PutUint64(digest[w*8:(w+1)*8], acc[i][w])
		}
		h := sha256.Sum256(digest[:])
		buckets[i].Hash = hex.EncodeToString(h[:])
	}
	return buckets, rawRows, readPK, projectedCols, nil
}

type edgeTargetColumnProjector struct {
	expectedColSet map[string]bool
	useAllow       bool
	allow          map[string]bool
	excl           map[string]bool
}

func newEdgeTargetColumnProjector(edgeRule *rules.EdgeTableRule, resolvedTargetPK string, expectedColSet map[string]bool) *edgeTargetColumnProjector {
	p := &edgeTargetColumnProjector{expectedColSet: expectedColSet}
	if len(edgeRule.IncludeColumns) == 0 && len(edgeRule.ExcludeColumns) == 0 {
		return p
	}
	mapCol := func(src string) string {
		if dst, ok := edgeRule.ColumnMapping[src]; ok && strings.TrimSpace(dst) != "" {
			return strings.TrimSpace(dst)
		}
		return src
	}
	mandatory := make(map[string]bool)
	pkSpec := resolvedTargetPK
	if pkSpec == "" {
		pkSpec = edgeRule.EffectiveTargetPK()
	}
	for _, c := range strings.Split(pkSpec, ",") {
		if tc := strings.TrimSpace(c); tc != "" {
			mandatory[tc] = true
		}
	}
	for _, tr := range edgeRule.ColumnTransforms {
		mandatory[mapCol(tr.Column)] = true
	}
	for _, f := range edgeRule.RowFilters {
		mandatory[mapCol(f.Column)] = true
	}
	if edgeRule.OwnerColumn != "" {
		mandatory[mapCol(edgeRule.OwnerColumn)] = true
	}
	if len(edgeRule.IncludeColumns) > 0 {
		p.useAllow = true
		p.allow = make(map[string]bool, len(edgeRule.IncludeColumns)+len(mandatory))
		for _, c := range edgeRule.IncludeColumns {
			p.allow[mapCol(c)] = true
		}
		for c := range mandatory {
			p.allow[c] = true
		}
		return p
	}
	srcExcluded := make(map[string]bool, len(edgeRule.ExcludeColumns))
	for _, c := range edgeRule.ExcludeColumns {
		srcExcluded[c] = true
	}
	mappedTargets := make(map[string]bool, len(edgeRule.ColumnMapping))
	for src, dst := range edgeRule.ColumnMapping {
		if dst = strings.TrimSpace(dst); dst != "" && !srcExcluded[src] {
			mappedTargets[dst] = true
		}
	}
	p.excl = make(map[string]bool, len(edgeRule.ExcludeColumns))
	for _, c := range edgeRule.ExcludeColumns {
		mc := mapCol(c)
		if !mandatory[mc] && !mappedTargets[mc] {
			p.excl[mc] = true
		}
	}
	return p
}

func (p *edgeTargetColumnProjector) project(row map[string]any) map[string]any {
	if row == nil {
		return nil
	}
	out := make(map[string]any, len(row))
	if p.useAllow {
		for k, v := range row {
			if p.allow[k] && (len(p.expectedColSet) == 0 || p.expectedColSet[k]) {
				out[k] = v
			}
		}
		return out
	}
	if len(p.excl) > 0 {
		for k, v := range row {
			if !p.excl[k] && (len(p.expectedColSet) == 0 || p.expectedColSet[k]) {
				out[k] = v
			}
		}
		return out
	}
	for k, v := range row {
		if len(p.expectedColSet) > 0 && !p.expectedColSet[k] {
			continue
		}
		out[k] = v
	}
	return out
}

func projectTargetColumnsForEdge(edgeRule *rules.EdgeTableRule, row map[string]any, resolvedTargetPK string, expectedColSet map[string]bool) map[string]any {
	return newEdgeTargetColumnProjector(edgeRule, resolvedTargetPK, expectedColSet).project(row)
}

func bucketIndexForPK(pk string) int {
	var h uint32 = 2166136261
	for i := 0; i < len(pk); i++ {
		h ^= uint32(pk[i])
		h *= 16777619
	}
	return int(h % reconcile.DefaultBucketCount)
}

// CompareEdge runs Two-Phase 16-bucket Merkle v2 audit along a single SyncEdge for sourceTable,
// automatically applying edge-level filtering, column projection, masking, and target table rename.
func (a *NodeAgent) CompareEdge(ctx context.Context, edgeID, sourceTable string) (*model.AuditReport, error) {
	rep, _, _, err := a.compareEdgeInternal(ctx, edgeID, sourceTable)
	return rep, err
}

func (a *NodeAgent) compareEdgeInternal(ctx context.Context, edgeID, sourceTable string) (*model.AuditReport, string, string, error) {
	if a.auditJobs.Add(1) > maxConcurrentAuditStreams {
		a.auditJobs.Add(-1)
		return nil, "", "", fmt.Errorf("concurrent audit limit reached (%d); please retry shortly", maxConcurrentAuditStreams)
	}
	defer a.auditJobs.Add(-1)

	cfg := a.Engine.Config()
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		return nil, "", "", fmt.Errorf("graph mode is not active")
	}
	edge, ok := cfg.Graph.GetEdge(edgeID)
	if !ok || edge == nil {
		return nil, "", "", fmt.Errorf("edge %q not found", edgeID)
	}
	if !edge.Enabled {
		return nil, "", "", fmt.Errorf("edge %q is disabled", edgeID)
	}
	srcNode, okS := cfg.Graph.GetNode(edge.SourceNodeID)
	tgtNode, okT := cfg.Graph.GetNode(edge.TargetNodeID)
	if !okS || !okT {
		return nil, "", "", fmt.Errorf("edge %q endpoints missing", edgeID)
	}
	me, _ := cfg.Graph.GetNode(a.Engine.NodeID())
	if me == nil {
		me = &topology.GraphNode{ID: a.Engine.NodeID(), Online: true}
	}

	fetchSide := func(node *topology.GraphNode, role string, includeRows bool, bucketIDs []int, expectedCols []string) ([]model.AuditBucket, map[string]map[string]any, string, []string, error) {
		if node.ID == a.Engine.NodeID() {
			var filter map[int]bool
			if len(bucketIDs) > 0 {
				filter = make(map[int]bool, len(bucketIDs))
				for _, id := range bucketIDs {
					filter[id] = true
				}
			}
			return a.ComputeEdgeAuditBucketsLocalDetailed(ctx, edgeID, role, sourceTable, includeRows, filter, reconcile.HashVersion2, expectedCols)
		}
		resp, err := a.Client.FetchAuditBucketsGraph(ctx, cfg.Graph, edge, node, me, transport.AuditBucketsRequest{
			TableName:        sourceTable,
			EdgeID:           edgeID,
			EdgeRole:         role,
			IncludeRowHashes: includeRows,
			BucketIDs:        bucketIDs,
			HashVersion:      reconcile.HashVersion2,
			ExpectedColumns:  expectedCols,
		})
		if err != nil {
			return nil, nil, "", nil, err
		}
		return resp.Buckets, resp.Rows, resp.ResolvedPK, resp.ProjectedColumns, nil
	}

	// Phase 1: 16 digests only (pass source projected columns to target for IGNORE_EXTRA_COLS parity)
	srcBuckets, _, srcResolvedPK, projectedCols, err := fetchSide(srcNode, "source", false, nil, nil)
	if err != nil {
		return nil, "", "", fmt.Errorf("audit source %s on edge %s: %w", srcNode.ID, edgeID, err)
	}
	tgtBuckets, _, tgtResolvedPK, _, err := fetchSide(tgtNode, "target", false, nil, projectedCols)
	if err != nil {
		return nil, "", "", fmt.Errorf("audit target %s on edge %s: %w", tgtNode.ID, edgeID, err)
	}

	var divergent []int
	srcTotal, tgtTotal, matched := 0, 0, 0
	mergedBuckets := make([]model.AuditBucket, reconcile.DefaultBucketCount)
	for i := 0; i < reconcile.DefaultBucketCount && i < len(srcBuckets) && i < len(tgtBuckets); i++ {
		srcTotal += srcBuckets[i].RowCount
		tgtTotal += tgtBuckets[i].RowCount
		div := srcBuckets[i].Hash != tgtBuckets[i].Hash || srcBuckets[i].RowCount != tgtBuckets[i].RowCount
		mergedBuckets[i] = model.AuditBucket{
			BucketID:  i,
			RowCount:  srcBuckets[i].RowCount,
			Hash:      srcBuckets[i].Hash,
			Divergent: div,
		}
		if div {
			divergent = append(divergent, i)
		} else {
			matched += srcBuckets[i].RowCount
		}
	}

	report := &model.AuditReport{
		SourceNodeID:     srcNode.ID,
		TargetNodeID:     tgtNode.ID,
		TableName:        sourceTable,
		CheckedAt:        time.Now(),
		HashVersion:      reconcile.HashVersion2,
		Consistent:       len(divergent) == 0,
		SourceRowCount:   srcTotal,
		TargetRowCount:   tgtTotal,
		MatchedCount:     matched,
		MissingOnTarget:  []model.AuditRowDiff{},
		ExtraOnTarget:    []model.AuditRowDiff{},
		MismatchedRows:   []model.AuditRowDiff{},
		DifferenceCounts: &model.AuditDifferenceCounts{},
		Buckets:          mergedBuckets,
	}
	if len(divergent) == 0 {
		return report, srcResolvedPK, tgtResolvedPK, nil
	}

	// Phase 2: fetch row hashes & payloads ONLY for divergent buckets, recursively splitting bucket batches
	// on HTTP 413 PayloadTooLargeError so large divergent tables never fail mid-audit!
	var fetchDivergentSide func(node *topology.GraphNode, role string, bucketIDs []int, expectedCols []string) ([]model.AuditBucket, map[string]map[string]any, error)
	fetchDivergentSide = func(node *topology.GraphNode, role string, bucketIDs []int, expectedCols []string) ([]model.AuditBucket, map[string]map[string]any, error) {
		bList, rowsMap, _, _, fErr := fetchSide(node, role, true, bucketIDs, expectedCols)
		if fErr == nil {
			return bList, rowsMap, nil
		}
		if len(bucketIDs) > 1 && transport.IsPayloadTooLargeError(fErr) {
			mid := len(bucketIDs) / 2
			leftB, leftR, lErr := fetchDivergentSide(node, role, bucketIDs[:mid], expectedCols)
			if lErr != nil {
				return nil, nil, lErr
			}
			rightB, rightR, rErr := fetchDivergentSide(node, role, bucketIDs[mid:], expectedCols)
			if rErr != nil {
				return nil, nil, rErr
			}
			mergedB := make([]model.AuditBucket, reconcile.DefaultBucketCount)
			for i := range mergedB {
				mergedB[i].BucketID = i
			}
			for _, id := range bucketIDs[:mid] {
				if id >= 0 && id < len(leftB) {
					mergedB[id] = leftB[id]
				}
			}
			for _, id := range bucketIDs[mid:] {
				if id >= 0 && id < len(rightB) {
					mergedB[id] = rightB[id]
				}
			}
			mergedR := make(map[string]map[string]any, len(leftR)+len(rightR))
			for k, v := range leftR {
				mergedR[k] = v
			}
			for k, v := range rightR {
				mergedR[k] = v
			}
			return mergedB, mergedR, nil
		}
		return nil, nil, fErr
	}
	srcDiv, srcRows, err := fetchDivergentSide(srcNode, "source", divergent, nil)
	if err != nil {
		return nil, "", "", err
	}
	tgtDiv, tgtRows, err := fetchDivergentSide(tgtNode, "target", divergent, projectedCols)
	if err != nil {
		return nil, "", "", err
	}
	for _, bID := range divergent {
		if bID < 0 || bID >= len(srcDiv) || bID >= len(tgtDiv) {
			continue
		}
		sMap := srcDiv[bID].RowHash
		tMap := tgtDiv[bID].RowHash
		for pk, sh := range sMap {
			th, ok := tMap[pk]
			if !ok {
				report.MissingOnTarget = append(report.MissingOnTarget, model.AuditRowDiff{
					PKValue: pk, SourceHash: sh, SourceRow: srcRows[pk],
				})
			} else if sh != th {
				report.MismatchedRows = append(report.MismatchedRows, model.AuditRowDiff{
					PKValue: pk, SourceHash: sh, TargetHash: th, SourceRow: srcRows[pk], TargetRow: tgtRows[pk],
				})
			} else {
				report.MatchedCount++
			}
		}
		for pk, th := range tMap {
			if _, ok := sMap[pk]; !ok {
				report.ExtraOnTarget = append(report.ExtraOnTarget, model.AuditRowDiff{
					PKValue: pk, TargetHash: th, TargetRow: tgtRows[pk],
				})
			}
		}
	}
	report.DifferenceCounts = &model.AuditDifferenceCounts{
		Missing:  len(report.MissingOnTarget),
		Mismatch: len(report.MismatchedRows),
		Extra:    len(report.ExtraOnTarget),
	}
	report.Consistent = len(report.MissingOnTarget) == 0 && len(report.MismatchedRows) == 0 && len(report.ExtraOnTarget) == 0
	return report, srcResolvedPK, tgtResolvedPK, nil
}

// EdgeRepairOptions customizes RepairEdge execution for gap recovery, bidirectional reverse-role recovery,
// and 2-phase FK-safe multi-table repair ("upserts" Parent->Child followed by "deletes" Child->Parent).
type EdgeRepairOptions struct {
	GapRecovery bool
	Reverse     bool
	Phase       string // "" (full), "upserts", or "deletes"
}

// RepairEdge heals drift found by CompareEdge along a graph SyncEdge, respecting edge rules,
// tombstone protection (in MERGE_* modes), live CAS guards, chunked payload packing, and direction safety.
func (a *NodeAgent) RepairEdge(ctx context.Context, edgeID, sourceTable string, mode model.ReconcileRepairMode) (*model.AuditReport, *model.RepairBreakdown, error) {
	return a.repairEdgeInternal(ctx, edgeID, sourceTable, mode, EdgeRepairOptions{})
}

// RepairEdgeForGap executes gap-recovery-safe RepairEdge where ExtraOnTarget rows are NOT pushed back
// onto the source in MERGE_* modes (preventing purged source delete tombstones from resurrecting).
func (a *NodeAgent) RepairEdgeForGap(ctx context.Context, edgeID, sourceTable string, mode model.ReconcileRepairMode) (*model.AuditReport, *model.RepairBreakdown, error) {
	return a.repairEdgeInternal(ctx, edgeID, sourceTable, mode, EdgeRepairOptions{GapRecovery: true})
}

// RepairEdgeWithOptions executes RepairEdge with explicit GapRecovery, Reverse, and FK Phase controls.
func (a *NodeAgent) RepairEdgeWithOptions(ctx context.Context, edgeID, sourceTable string, mode model.ReconcileRepairMode, opts EdgeRepairOptions) (*model.AuditReport, *model.RepairBreakdown, error) {
	return a.repairEdgeInternal(ctx, edgeID, sourceTable, mode, opts)
}

func (a *NodeAgent) repairEdgeInternal(ctx context.Context, edgeID, sourceTable string, mode model.ReconcileRepairMode, opts EdgeRepairOptions) (*model.AuditReport, *model.RepairBreakdown, error) {
	gapRecovery := opts.GapRecovery
	reverse := opts.Reverse
	phase := opts.Phase
	if phase != "" && phase != "upserts" && phase != "deletes" {
		return nil, nil, fmt.Errorf("invalid edge repair phase %q", phase)
	}
	ctx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		return nil, nil, storage.ErrLeaseFenced
	}
	releaseEdgeLock, err := a.acquireWholeDBLock("edge-repair:" + edgeID + ":" + sourceTable)
	if err != nil {
		return nil, nil, err
	}
	defer releaseEdgeLock()

	cfg := a.Engine.Config()
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		return nil, nil, fmt.Errorf("graph mode is not active")
	}
	edge, ok := cfg.Graph.GetEdge(edgeID)
	if !ok || edge == nil {
		return nil, nil, fmt.Errorf("edge %q not found", edgeID)
	}
	if !edge.Enabled {
		return nil, nil, fmt.Errorf("edge %q is disabled", edgeID)
	}
	effRules := rules.ResolveEffectiveEdgeRules(edge, cfg.RuleTemplates, cfg.EdgeBindings)
	edgeRule, ok := rules.MatchEdgeTableRule(effRules, sourceTable)
	if !ok || edgeRule == nil {
		return nil, nil, fmt.Errorf("no matching rule for %q on edge %q", sourceTable, edgeID)
	}
	if reverse && (!edge.Bidirectional || edgeRule.IsMutatingOrLossy()) {
		return nil, nil, fmt.Errorf("reverse edge repair is only allowed on non-mutating bidirectional edges (edge %q)", edgeID)
	}
	if mode == "" {
		if !edge.Bidirectional || edgeRule.IsMutatingOrLossy() {
			mode = model.RepairModeSourceWins
		} else {
			mode = model.RepairModeMergeKeepSource
		}
	} else {
		validMode, vErr := ValidateRepairMode(mode)
		if vErr != nil {
			return nil, nil, vErr
		}
		mode = validMode
	}
	if (!edge.Bidirectional || edgeRule.IsMutatingOrLossy()) && mode != model.RepairModeSourceWins {
		return nil, nil, fmt.Errorf("unidirectional or transforming edge %q only supports SOURCE_WINS repair to prevent reverse data corruption", edgeID)
	}
	if capErr := a.checkRepairCapacity(ctx); capErr != nil {
		return nil, nil, capErr
	}

	report, srcResolvedPK, tgtResolvedPK, err := a.compareEdgeInternal(ctx, edgeID, sourceTable)
	if err != nil {
		return nil, nil, err
	}

	srcNode, _ := cfg.Graph.GetNode(edge.SourceNodeID)
	tgtNode, _ := cfg.Graph.GetNode(edge.TargetNodeID)
	targetTable := edgeRule.EffectiveTargetTable(sourceTable)
	sourcePK := strings.TrimSpace(edgeRule.PrimaryKey)
	if sourcePK == "" {
		sourcePK = srcResolvedPK
	}
	if sourcePK == "" {
		sourcePK = "id"
	}
	targetPK := edgeRule.EffectiveTargetPKFor(sourcePK)
	if targetPK == "" {
		targetPK = tgtResolvedPK
	}
	if targetPK == "" {
		targetPK = sourcePK
	}

	// When reverse == true (bidirectional edge where edge.TargetNodeID is the authoritative recovery source),
	// swap effective source/target nodes and flip MissingOnTarget <-> ExtraOnTarget & Source/Target row fields.
	effSrcNode, effTgtNode := srcNode, tgtNode
	effSrcTable, effTgtTable := sourceTable, targetTable
	effSrcPK, effTgtPK := sourcePK, targetPK
	missingDiffs := report.MissingOnTarget
	extraDiffs := report.ExtraOnTarget
	mismatchDiffs := report.MismatchedRows
	if reverse {
		effSrcNode, effTgtNode = tgtNode, srcNode
		effSrcTable, effTgtTable = targetTable, sourceTable
		effSrcPK, effTgtPK = targetPK, sourcePK
		missingDiffs = make([]model.AuditRowDiff, len(report.ExtraOnTarget))
		for i, d := range report.ExtraOnTarget {
			missingDiffs[i] = model.AuditRowDiff{
				PKValue:    d.PKValue,
				SourceHash: d.TargetHash,
				SourceRow:  d.TargetRow,
			}
		}
		extraDiffs = make([]model.AuditRowDiff, len(report.MissingOnTarget))
		for i, d := range report.MissingOnTarget {
			extraDiffs[i] = model.AuditRowDiff{
				PKValue:    d.PKValue,
				TargetHash: d.SourceHash,
				TargetRow:  d.SourceRow,
			}
		}
		mismatchDiffs = make([]model.AuditRowDiff, len(report.MismatchedRows))
		for i, d := range report.MismatchedRows {
			mismatchDiffs[i] = model.AuditRowDiff{
				PKValue:    d.PKValue,
				SourceHash: d.TargetHash,
				TargetHash: d.SourceHash,
				SourceRow:  d.TargetRow,
				TargetRow:  d.SourceRow,
			}
		}
	}

	bd := &model.RepairBreakdown{
		RepairID:     uuid.NewString(),
		SourceNodeID: effSrcNode.ID,
		TargetNodeID: effTgtNode.ID,
		RepairMode:   mode,
	}
	if report.Consistent {
		bd.Verified = true
		bd.VerifyStatus = "NOOP"
		return report, bd, nil
	}

	me, _ := cfg.Graph.GetNode(a.Engine.NodeID())
	if me == nil {
		me = &topology.GraphNode{ID: a.Engine.NodeID(), Online: true}
	}

	// Fetch row metadata on target/source in MERGE_* modes (chunked, bastion/ZonePolicy-aware, FAIL CLOSED!)
	// so transient network/DB errors can NEVER silently resurrect intentionally deleted tombstones!
	fetchMetas := func(node *topology.GraphNode, tbl string, pks []string) (map[string]*conflict.RowMeta, error) {
		if len(pks) == 0 || node == nil {
			return nil, nil
		}
		if node.ID == a.Engine.NodeID() {
			if batchDB, ok := a.Engine.DB().(storage.BatchCapableAdapter); ok {
				return batchDB.BatchGetRowMeta(ctx, tbl, pks)
			}
			m := make(map[string]*conflict.RowMeta, len(pks))
			for _, pk := range pks {
				rm, err := a.Engine.DB().GetRowMeta(ctx, tbl, pk)
				if err != nil {
					return nil, err
				}
				if rm != nil {
					m[pk] = rm
				}
			}
			return m, nil
		}
		out := make(map[string]*conflict.RowMeta, len(pks))
		const chunkSize = 100
		for start := 0; start < len(pks); start += chunkSize {
			end := start + chunkSize
			if end > len(pks) {
				end = len(pks)
			}
			chunkMetas, err := a.Client.FetchRowMetaBatchGraph(ctx, cfg.Graph, edge, node, me, tbl, pks[start:end])
			if err != nil {
				return nil, fmt.Errorf("fetch tombstone metadata from %s.%s (failing closed to prevent resurrection): %w", node.ID, tbl, err)
			}
			for k, v := range chunkMetas {
				out[k] = v
			}
		}
		return out, nil
	}

	var targetTombstones, sourceTombstones map[string]*conflict.RowMeta
	if mode != model.RepairModeSourceWins {
		if len(missingDiffs) > 0 && phase != "deletes" {
			pks := make([]string, len(missingDiffs))
			for i, d := range missingDiffs {
				pks[i] = d.PKValue
			}
			var metaErr error
			targetTombstones, metaErr = fetchMetas(effTgtNode, effTgtTable, pks)
			if metaErr != nil {
				return report, bd, metaErr
			}
		}
		if len(extraDiffs) > 0 && phase != "upserts" {
			pks := make([]string, len(extraDiffs))
			for i, d := range extraDiffs {
				pks[i] = d.PKValue
			}
			var metaErr error
			sourceTombstones, metaErr = fetchMetas(effSrcNode, effSrcTable, pks)
			if metaErr != nil {
				return report, bd, metaErr
			}
		}
	}

	now := time.Now()
	var toTargetUpserts, toTargetDeletes, toSource []model.SyncEvent

	// Build CAS-guarded repair events toward Effective Target
	if phase != "deletes" {
		for _, d := range missingDiffs {
			if targetTombstones != nil && conflict.IsDeletedRowMeta(targetTombstones[d.PKValue]) {
				bd.TombstoneProtectedCount++
				continue
			}
			toTargetUpserts = append(toTargetUpserts, model.SyncEvent{
				EventID:        "edge-repair-" + uuid.NewString(),
				EdgeID:         edgeID,
				TableName:      effTgtTable,
				SourceTable:    effSrcTable,
				Op:             model.OpRepairUpsert,
				PKColumn:       effTgtPK,
				PKValue:        d.PKValue,
				OriginNodeID:   effSrcNode.ID,
				OriginLevel:    effSrcNode.LegacyLevel,
				OriginPriority: effSrcNode.Priority,
				Hops:           []string{effSrcNode.ID},
				HLC:            a.Engine.Clock().Now(),
				AfterData:      d.SourceRow,
				ExpectedAbsent: true,
				ConfigVersion:  cfg.Version,
				CreatedAt:      now,
			})
		}
		for _, d := range mismatchDiffs {
			if mode == model.RepairModeMergeKeepTarget {
				toSource = append(toSource, model.SyncEvent{
					EventID:             "edge-repair-" + uuid.NewString(),
					EdgeID:              edgeID,
					TableName:           effSrcTable,
					Op:                  model.OpRepairUpsert,
					PKColumn:            effSrcPK,
					PKValue:             d.PKValue,
					OriginNodeID:        effTgtNode.ID,
					OriginLevel:         effTgtNode.LegacyLevel,
					OriginPriority:      effTgtNode.Priority,
					Hops:                []string{effTgtNode.ID},
					HLC:                 a.Engine.Clock().Now(),
					AfterData:           d.TargetRow,
					ExpectedTargetHash:  d.SourceHash,
					ExpectedHashVersion: reconcile.HashVersion2,
					ConfigVersion:       cfg.Version,
					CreatedAt:           now,
				})
			} else {
				toTargetUpserts = append(toTargetUpserts, model.SyncEvent{
					EventID:             "edge-repair-" + uuid.NewString(),
					EdgeID:              edgeID,
					TableName:           effTgtTable,
					SourceTable:         effSrcTable,
					Op:                  model.OpRepairUpsert,
					PKColumn:            effTgtPK,
					PKValue:             d.PKValue,
					OriginNodeID:        effSrcNode.ID,
					OriginLevel:         effSrcNode.LegacyLevel,
					OriginPriority:      effSrcNode.Priority,
					Hops:                []string{effSrcNode.ID},
					HLC:                 a.Engine.Clock().Now(),
					AfterData:           d.SourceRow,
					ExpectedTargetHash:  d.TargetHash,
					ExpectedHashVersion: reconcile.HashVersion2,
					ConfigVersion:       cfg.Version,
					CreatedAt:           now,
				})
			}
		}
	}
	if phase != "upserts" {
		for _, d := range extraDiffs {
			if mode == model.RepairModeSourceWins {
				toTargetDeletes = append(toTargetDeletes, model.SyncEvent{
					EventID:             "edge-repair-" + uuid.NewString(),
					EdgeID:              edgeID,
					TableName:           effTgtTable,
					SourceTable:         effSrcTable,
					Op:                  model.OpRevokeDelete,
					PKColumn:            effTgtPK,
					PKValue:             d.PKValue,
					OriginNodeID:        effSrcNode.ID,
					OriginLevel:         effSrcNode.LegacyLevel,
					OriginPriority:      effSrcNode.Priority,
					Hops:                []string{effSrcNode.ID},
					HLC:                 a.Engine.Clock().Now(),
					BeforeData:          d.TargetRow,
					ExpectedTargetHash:  d.TargetHash,
					ExpectedHashVersion: reconcile.HashVersion2,
					ConfigVersion:       cfg.Version,
					CreatedAt:           now,
				})
			} else {
				// During history-gap recovery, source delete tombstones may have been pruned; never resurrect
				// target-only rows back onto source (matching Tree-mode repair_planning.go gap-recovery guard!).
				if gapRecovery || (sourceTombstones != nil && conflict.IsDeletedRowMeta(sourceTombstones[d.PKValue])) {
					bd.TombstoneProtectedCount++
					continue
				}
				toSource = append(toSource, model.SyncEvent{
					EventID:        "edge-repair-" + uuid.NewString(),
					EdgeID:         edgeID,
					TableName:      effSrcTable,
					Op:             model.OpRepairUpsert,
					PKColumn:       effSrcPK,
					PKValue:        d.PKValue,
					OriginNodeID:   effTgtNode.ID,
					OriginLevel:    effTgtNode.LegacyLevel,
					OriginPriority: effTgtNode.Priority,
					Hops:           []string{effTgtNode.ID},
					HLC:            a.Engine.Clock().Now(),
					AfterData:      d.TargetRow,
					ExpectedAbsent: true,
					ConfigVersion:  cfg.Version,
					CreatedAt:      now,
				})
			}
		}
	}

	// Enforce RepairJobMaxMB cap on in-memory planned edge repair events so massive drifts fail cleanly
	// with ErrRepairQuota instead of exhausting node RAM.
	if maxJobMB := a.Tuning().RepairJobMaxMB; maxJobMB > 0 {
		jobLimitBytes := int64(maxJobMB) << 20
		var plannedBytes int64
		for _, batch := range [][]model.SyncEvent{toTargetUpserts, toTargetDeletes, toSource} {
			for i := range batch {
				plannedBytes += 256 + int64(len(batch[i].PKValue))
				for k, v := range batch[i].AfterData {
					plannedBytes += int64(len(k) + 8)
					if s, ok := v.(string); ok {
						plannedBytes += int64(len(s))
					} else if b, ok := v.([]byte); ok {
						plannedBytes += int64(len(b))
					}
				}
				for k, v := range batch[i].BeforeData {
					plannedBytes += int64(len(k) + 8)
					if s, ok := v.(string); ok {
						plannedBytes += int64(len(s))
					} else if b, ok := v.([]byte); ok {
						plannedBytes += int64(len(b))
					}
				}
				if plannedBytes > jobLimitBytes {
					return report, bd, fmt.Errorf("%w: edge %s repair plan exceeded %d MiB limit", storage.ErrRepairQuota, edgeID, maxJobMB)
				}
			}
		}
	}

	// Deliver in size-bounded chunks (never hitting HTTP 413 on large table repairs) attributing logical fromID!
	deliver := func(dst *topology.GraphNode, fromID string, evts []model.SyncEvent) (*model.PushResponse, error) {
		total := &model.PushResponse{}
		if len(evts) == 0 {
			return total, nil
		}
		if dst.ID == a.Engine.NodeID() {
			return a.Engine.ApplyBatchForEdge(ctx, fromID, edgeID, evts)
		}
		budget := a.maxBodyBytes()
		if cm := a.Client.MaxBodyBytes(); cm > 0 && cm < budget {
			budget = cm
		}
		chunkMaxCount := len(evts)
		for idx := 0; idx < len(evts); {
			rem := len(evts) - idx
			if chunkMaxCount <= 0 || chunkMaxCount > rem {
				chunkMaxCount = rem
			}
			chunk, _, ovErr, packErr := transport.PackPushRequestPrefixWithEdge(fromID, edgeID, evts[idx:], chunkMaxCount, budget)
			if packErr != nil {
				return total, packErr
			}
			if ovErr != nil {
				return total, ovErr
			}
			pr, err := a.Client.PushEdgeFrom(ctx, cfg.Graph, edge, dst, me, fromID, chunk)
			if err != nil && transport.IsPayloadTooLargeError(err) {
				if hint := transport.ExtractMaxBodyHint(err); hint > 0 && hint < budget {
					budget = hint
				} else {
					budget = max(int64(4096), budget/2)
				}
				if len(chunk) > 1 {
					chunkMaxCount = max(1, len(chunk)/2)
					continue
				}
			}
			if err != nil {
				return total, err
			}
			total.Applied += pr.Applied
			total.SkippedIdemp += pr.SkippedIdemp
			total.ConcurrentSkipped += pr.ConcurrentSkipped
			total.DLQCount += pr.DLQCount
			idx += len(chunk)
		}
		return total, nil
	}

	bd.PlannedCount = len(toTargetUpserts) + len(toTargetDeletes) + len(toSource)
	bd.ToTargetRows = len(toTargetUpserts) + len(toTargetDeletes)
	bd.ToSourceRows = len(toSource)

	accum := func(pr *model.PushResponse, isDelete bool) {
		if pr == nil {
			return
		}
		bd.AppliedCount += pr.Applied
		if isDelete {
			bd.DeletedRows += pr.Applied
		}
		bd.SkippedCount += pr.SkippedIdemp
		bd.ConcurrentSkippedCount += pr.ConcurrentSkipped
		bd.DLQCount += pr.DLQCount
		bd.TotalRepaired = bd.AppliedCount
	}

	if len(toTargetUpserts) > 0 {
		pr, err := deliver(effTgtNode, effSrcNode.ID, toTargetUpserts)
		accum(pr, false)
		if err != nil {
			return report, bd, err
		}
	}
	if len(toTargetDeletes) > 0 {
		pr, err := deliver(effTgtNode, effSrcNode.ID, toTargetDeletes)
		accum(pr, true)
		if err != nil {
			return report, bd, err
		}
	}
	if len(toSource) > 0 {
		pr, err := deliver(effSrcNode, effTgtNode.ID, toSource)
		accum(pr, false)
		if err != nil {
			return report, bd, err
		}
	}

	if phase != "" {
		// In 2-phase FK-safe multi-table mode ("upserts" or "deletes"), the orchestrator verifies
		// final consistency after both phases finish across all tables.
		bd.VerifyStatus = "PHASE_" + strings.ToUpper(phase)
		return report, bd, nil
	}

	// Re-verify post-repair
	verifiedReport, vErr := a.CompareEdge(ctx, edgeID, sourceTable)
	if vErr != nil {
		bd.Verified = false
		bd.VerifyStatus = "VERIFY_FAILED"
		bd.VerifyError = vErr.Error()
		return report, bd, nil
	}
	bd.Verified = verifiedReport.Consistent
	if verifiedReport.Consistent {
		bd.VerifyStatus = "CONSISTENT"
	} else {
		bd.VerifyStatus = "DRIFT_REMAINING"
	}
	return verifiedReport, bd, nil
}
