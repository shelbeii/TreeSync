package conflict

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/rules"
)

// Action indicates how the engine should apply a resolved event.
type Action string

const (
	ActionApplyRemote Action = "APPLY_REMOTE"
	ActionKeepLocal   Action = "KEEP_LOCAL"
	ActionApplyMerged Action = "APPLY_MERGED"
	ActionQueueManual Action = "QUEUE_MANUAL"

	// DeletedMetaSentinel is stored inside RowMeta.ColStamps when a row is deleted/revoked,
	// allowing safe GC reclamation of old deleted-row tombstones without ever touching active rows
	// and without requiring schema migration. '$' is disallowed in SQL identifiers -> zero collision.
	DeletedMetaSentinel = "$treesync_deleted"
)

// ColStamp records the winning HLC and origin for a single column (enabling LWW-Element-Map CRDT field merges).
type ColStamp struct {
	HLC         hlc.Timestamp `json:"hlc"`
	OriginNode  string        `json:"origin_node"`
	OriginLevel int           `json:"origin_level"`
}

// RowMeta holds sidecar synchronization version & ownership metadata for a single row without altering business table schemas.
type RowMeta struct {
	TableName          string              `json:"table_name"`
	PKValue            string              `json:"pk_value"`
	LastHLC            hlc.Timestamp       `json:"last_hlc"`
	LastOriginNode     string              `json:"last_origin_node"`
	LastOriginLevel    int                 `json:"last_origin_level"`
	LastOriginPriority int                 `json:"last_origin_priority,omitempty"`
	LastEventID        string              `json:"last_event_id"`
	OwnerNodeID        string              `json:"owner_node_id,omitempty"` // TreeSync-managed logical owner node (zero-intrusion sidecar ownership)
	ColStamps          map[string]ColStamp `json:"col_stamps"`
}

// IsDeletedRowMeta reports whether meta represents a deleted-row tombstone safe for retention GC once expired.
func IsDeletedRowMeta(meta *RowMeta) bool {
	if meta == nil || meta.ColStamps == nil {
		return false
	}
	_, ok := meta.ColStamps[DeletedMetaSentinel]
	return ok
}

// IncomingEvent carries the fields needed by a conflict resolver.
type IncomingEvent struct {
	EventID        string
	Op             string // INSERT, UPDATE, DELETE, REVOKE_DELETE
	HLC            hlc.Timestamp
	BaseHLC        hlc.Timestamp
	OriginNode     string
	OriginLevel    int
	OriginPriority int
	BeforeData     map[string]any
	AfterData      map[string]any
	ChangedCols    []string
}

// ResolutionResult is the deterministic output of conflict resolution.
type ResolutionResult struct {
	ConflictDetected bool
	Action           Action
	FinalData        map[string]any
	UpdatedColStamps map[string]ColStamp
	WinnerHLC        hlc.Timestamp
	WinnerOrigin     string
	WinnerLevel      int
	WinnerPriority   int
	Summary          string
}

// Resolver is the pluggable interface for conflict resolution strategies.
type Resolver interface {
	Name() rules.ConflictStrategy
	Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult
}

var (
	registryMu sync.RWMutex
	registry   = map[rules.ConflictStrategy]Resolver{}
)

func init() {
	Register(&HLCLWWResolver{})
	Register(&HigherLevelWinsResolver{})
	Register(&LowerLevelWinsResolver{})
	Register(&FieldMergeResolver{})
	Register(&ManualReviewResolver{})
	Register(&NodePriorityWinsResolver{})
	Register(&SourceWinsResolver{})
	Register(&TargetWinsResolver{})
}

// Register adds or replaces a conflict resolution plugin.
func Register(r Resolver) {
	registryMu.Lock()
	defer registryMu.Unlock()
	registry[r.Name()] = r
}

// Get retrieves a conflict resolver plugin by strategy name (defaulting to HLC_LWW).
func Get(strategy rules.ConflictStrategy) Resolver {
	registryMu.RLock()
	defer registryMu.RUnlock()
	if r, ok := registry[strategy]; ok {
		return r
	}
	return registry[rules.ConflictHLCLWW]
}

// DetectConcurrent reports whether incoming conflicts with localMeta.
// No conflict if:
//   - No local row metadata exists yet (fresh insert / unknown row)
//   - Incoming explicitly builds on localMeta.LastHLC (causal successor: BaseHLC == LastHLC)
//   - Incoming originates from the exact same node with a strictly newer HLC
func DetectConcurrent(localMeta *RowMeta, incoming IncomingEvent) bool {
	if localMeta == nil || localMeta.LastHLC.IsZero() {
		return false
	}
	// If the incoming event explicitly declared local's exact HLC as its base, it is causally after local.
	if !incoming.BaseHLC.IsZero() && hlc.Compare(incoming.BaseHLC, localMeta.LastHLC) == 0 {
		return false
	}
	// Same origin node sequential updates never conflict; newer HLC wins.
	if incoming.OriginNode == localMeta.LastOriginNode {
		return false
	}
	// Different origin nodes without causal link -> concurrent modification!
	return true
}

func buildAllColStamps(data map[string]any, ts hlc.Timestamp, origin string, level int) map[string]ColStamp {
	stamps := make(map[string]ColStamp, len(data))
	for k := range data {
		stamps[k] = ColStamp{HLC: ts, OriginNode: origin, OriginLevel: level}
	}
	return stamps
}

func applyTombstoneState(stamps map[string]ColStamp, op string, ts hlc.Timestamp, origin string, level int) map[string]ColStamp {
	if stamps == nil {
		stamps = make(map[string]ColStamp)
	}
	if op == "DELETE" || op == "REVOKE_DELETE" {
		stamps[DeletedMetaSentinel] = ColStamp{HLC: ts, OriginNode: origin, OriginLevel: level}
	} else {
		delete(stamps, DeletedMetaSentinel)
	}
	return stamps
}

func cloneMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// inferTouchedColumns determines which columns an incoming event actually modified.
// Used identically on both cold-metadata (buildIncomingColStamps) and warm-metadata
// (FieldMergeResolver) paths so nodes with/without prior metadata stay CRDT-commutatively aligned.
func inferTouchedColumns(incoming IncomingEvent) map[string]bool {
	touched := make(map[string]bool, len(incoming.AfterData))
	if len(incoming.ChangedCols) > 0 {
		for _, c := range incoming.ChangedCols {
			touched[c] = true
		}
		return touched
	}
	if incoming.Op == "UPDATE" && len(incoming.BeforeData) > 0 {
		for col, afterVal := range incoming.AfterData {
			beforeVal, existed := incoming.BeforeData[col]
			if !existed || !targetWinsValuesEqual(beforeVal, afterVal) {
				touched[col] = true
			}
		}
		// Unconditionally return touched (even when empty on a no-op or source-only-column UPDATE)
		// so untouched columns are NEVER falsely marked modified and stamped with incoming.HLC!
		return touched
	}
	for k := range incoming.AfterData {
		touched[k] = true
	}
	return touched
}

func buildIncomingColStamps(incoming IncomingEvent) map[string]ColStamp {
	stamps := make(map[string]ColStamp, len(incoming.AfterData))
	if incoming.Op == "UPDATE" {
		touched := inferTouchedColumns(incoming)
		if len(touched) > 0 && len(touched) < len(incoming.AfterData) {
			for k := range incoming.AfterData {
				if touched[k] {
					stamps[k] = ColStamp{HLC: incoming.HLC, OriginNode: incoming.OriginNode, OriginLevel: incoming.OriginLevel}
				} else {
					// Leave untouched columns at BaseHLC (or zero) so a concurrent edit to another column
					// arriving later on a cold-metadata node is NEVER clobbered by this event's HLC!
					stamps[k] = ColStamp{HLC: incoming.BaseHLC, OriginNode: incoming.OriginNode, OriginLevel: incoming.OriginLevel}
				}
			}
			return stamps
		}
	}
	return buildAllColStamps(incoming.AfterData, incoming.HLC, incoming.OriginNode, incoming.OriginLevel)
}

func leanTombstoneStamps(op string, ts hlc.Timestamp, origin string, level int) map[string]ColStamp {
	if op == "DELETE" || op == "REVOKE_DELETE" {
		return map[string]ColStamp{
			DeletedMetaSentinel: {HLC: ts, OriginNode: origin, OriginLevel: level},
		}
	}
	return nil
}

// nonConflictAcceptLean handles non-conflicting applies for row-level strategies (HLC_LWW / HIGHER_LEVEL /
// LOWER_LEVEL / MANUAL_REVIEW) without allocating & serializing a wide ColStamps JSON map per row,
// while preserving DeletedMetaSentinel on tombstones.
func nonConflictAcceptLean(localMeta *RowMeta, incoming IncomingEvent) (ResolutionResult, bool) {
	if localMeta == nil || localMeta.LastHLC.IsZero() {
		return ResolutionResult{
			ConflictDetected: false,
			Action:           ActionApplyRemote,
			FinalData:        cloneMap(incoming.AfterData),
			UpdatedColStamps: leanTombstoneStamps(incoming.Op, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
			WinnerHLC:        incoming.HLC,
			WinnerOrigin:     incoming.OriginNode,
			WinnerLevel:      incoming.OriginLevel,
			WinnerPriority:   incoming.OriginPriority,
			Summary:          "clean apply (no prior row meta)",
		}, true
	}
	if !DetectConcurrent(localMeta, incoming) {
		if hlc.Compare(incoming.HLC, localMeta.LastHLC) >= 0 {
			return ResolutionResult{
				ConflictDetected: false,
				Action:           ActionApplyRemote,
				FinalData:        cloneMap(incoming.AfterData),
				UpdatedColStamps: leanTombstoneStamps(incoming.Op, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
				WinnerHLC:        incoming.HLC,
				WinnerOrigin:     incoming.OriginNode,
				WinnerLevel:      incoming.OriginLevel,
				WinnerPriority:   incoming.OriginPriority,
				Summary:          "causal apply",
			}, true
		}
		return ResolutionResult{
			ConflictDetected: false,
			Action:           ActionKeepLocal,
			FinalData:        nil,
			UpdatedColStamps: localMeta.ColStamps,
			WinnerHLC:        localMeta.LastHLC,
			WinnerOrigin:     localMeta.LastOriginNode,
			WinnerLevel:      localMeta.LastOriginLevel,
			WinnerPriority:   localMeta.LastOriginPriority,
			Summary:          "stale event ignored (older HLC)",
		}, true
	}
	return ResolutionResult{}, false
}

func nonConflictAccept(localMeta *RowMeta, incoming IncomingEvent) (ResolutionResult, bool) {
	if localMeta == nil || localMeta.LastHLC.IsZero() {
		stamps := applyTombstoneState(
			buildIncomingColStamps(incoming),
			incoming.Op, incoming.HLC, incoming.OriginNode, incoming.OriginLevel,
		)
		return ResolutionResult{
			ConflictDetected: false,
			Action:           ActionApplyRemote,
			FinalData:        cloneMap(incoming.AfterData),
			UpdatedColStamps: stamps,
			WinnerHLC:        incoming.HLC,
			WinnerOrigin:     incoming.OriginNode,
			WinnerLevel:      incoming.OriginLevel,
			WinnerPriority:   incoming.OriginPriority,
			Summary:          "clean apply (no prior row meta)",
		}, true
	}
	// Same origin node or causal successor: only apply if incoming HLC >= local HLC.
	if !DetectConcurrent(localMeta, incoming) {
		if hlc.Compare(incoming.HLC, localMeta.LastHLC) >= 0 {
			stamps := make(map[string]ColStamp, len(localMeta.ColStamps)+len(incoming.AfterData))
			for k, v := range localMeta.ColStamps {
				stamps[k] = v
			}
			var changedSet map[string]struct{}
			if len(incoming.ChangedCols) > 0 {
				changedSet = make(map[string]struct{}, len(incoming.ChangedCols))
				for _, c := range incoming.ChangedCols {
					changedSet[c] = struct{}{}
				}
			}
			for k := range incoming.AfterData {
				if changedSet == nil {
					stamps[k] = ColStamp{HLC: incoming.HLC, OriginNode: incoming.OriginNode, OriginLevel: incoming.OriginLevel}
				} else if _, changed := changedSet[k]; changed {
					stamps[k] = ColStamp{HLC: incoming.HLC, OriginNode: incoming.OriginNode, OriginLevel: incoming.OriginLevel}
				} else if _, ok := stamps[k]; !ok {
					// Pin untouched columns at prior row baseline (or incoming.BaseHLC) rather than ratcheting to incoming.HLC.
					baseHLC := localMeta.LastHLC
					baseOrigin := localMeta.LastOriginNode
					baseLevel := localMeta.LastOriginLevel
					if baseHLC.IsZero() {
						baseHLC = incoming.BaseHLC
						baseOrigin = incoming.OriginNode
						baseLevel = incoming.OriginLevel
					}
					stamps[k] = ColStamp{HLC: baseHLC, OriginNode: baseOrigin, OriginLevel: baseLevel}
				}
			}
			stamps = applyTombstoneState(stamps, incoming.Op, incoming.HLC, incoming.OriginNode, incoming.OriginLevel)
			return ResolutionResult{
				ConflictDetected: false,
				Action:           ActionApplyRemote,
				FinalData:        cloneMap(incoming.AfterData),
				UpdatedColStamps: stamps,
				WinnerHLC:        incoming.HLC,
				WinnerOrigin:     incoming.OriginNode,
				WinnerLevel:      incoming.OriginLevel,
				WinnerPriority:   incoming.OriginPriority,
				Summary:          "causal apply",
			}, true
		}
		return ResolutionResult{
			ConflictDetected: false,
			Action:           ActionKeepLocal,
			FinalData:        nil,
			UpdatedColStamps: localMeta.ColStamps,
			WinnerHLC:        localMeta.LastHLC,
			WinnerOrigin:     localMeta.LastOriginNode,
			WinnerLevel:      localMeta.LastOriginLevel,
			WinnerPriority:   localMeta.LastOriginPriority,
			Summary:          "stale event ignored (older HLC)",
		}, true
	}
	return ResolutionResult{}, false
}

// compareHLCTieBreak establishes a strict deterministic total order across nodes even on identical HLC timestamps.
func compareHLCTieBreak(aHLC hlc.Timestamp, aOrigin string, bHLC hlc.Timestamp, bOrigin string) int {
	if cmp := hlc.Compare(aHLC, bHLC); cmp != 0 {
		return cmp
	}
	if aOrigin > bOrigin {
		return 1
	}
	if aOrigin < bOrigin {
		return -1
	}
	return 0
}

// --- 1. HLC_LWW Resolver ---

type HLCLWWResolver struct{}

func (r *HLCLWWResolver) Name() rules.ConflictStrategy { return rules.ConflictHLCLWW }

func (r *HLCLWWResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	if res, handled := nonConflictAcceptLean(localMeta, incoming); handled {
		return res
	}
	cmp := compareHLCTieBreak(incoming.HLC, incoming.OriginNode, localMeta.LastHLC, localMeta.LastOriginNode)
	if cmp > 0 {
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionApplyRemote,
			FinalData:        cloneMap(incoming.AfterData),
			UpdatedColStamps: leanTombstoneStamps(incoming.Op, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
			WinnerHLC:        incoming.HLC,
			WinnerOrigin:     incoming.OriginNode,
			WinnerLevel:      incoming.OriginLevel,
			WinnerPriority:   incoming.OriginPriority,
			Summary:          fmt.Sprintf("HLC_LWW: remote %s (%s) beat local %s (%s)", incoming.OriginNode, incoming.HLC, localMeta.LastOriginNode, localMeta.LastHLC),
		}
	}
	return ResolutionResult{
		ConflictDetected: true,
		Action:           ActionKeepLocal,
		FinalData:        cloneMap(localData),
		UpdatedColStamps: localMeta.ColStamps,
		WinnerHLC:        localMeta.LastHLC,
		WinnerOrigin:     localMeta.LastOriginNode,
		WinnerLevel:      localMeta.LastOriginLevel,
		WinnerPriority:   localMeta.LastOriginPriority,
		Summary:          fmt.Sprintf("HLC_LWW: local %s (%s) beat remote %s (%s)", localMeta.LastOriginNode, localMeta.LastHLC, incoming.OriginNode, incoming.HLC),
	}
}

// --- 2. HIGHER_LEVEL_WINS Resolver (Group L0 > Branch L1 > Station L2) ---

type HigherLevelWinsResolver struct{}

func (r *HigherLevelWinsResolver) Name() rules.ConflictStrategy { return rules.ConflictHigherLevelWins }

func (r *HigherLevelWinsResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	if res, handled := nonConflictAcceptLean(localMeta, incoming); handled {
		return res
	}
	// Smaller level number = higher authority (Group=0 beats Branch=1 beats Station=2).
	remoteWins := false
	if incoming.OriginLevel < localMeta.LastOriginLevel {
		remoteWins = true
	} else if incoming.OriginLevel == localMeta.LastOriginLevel {
		remoteWins = compareHLCTieBreak(incoming.HLC, incoming.OriginNode, localMeta.LastHLC, localMeta.LastOriginNode) > 0
	}

	if remoteWins {
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionApplyRemote,
			FinalData:        cloneMap(incoming.AfterData),
			UpdatedColStamps: leanTombstoneStamps(incoming.Op, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
			WinnerHLC:        incoming.HLC,
			WinnerOrigin:     incoming.OriginNode,
			WinnerLevel:      incoming.OriginLevel,
			WinnerPriority:   incoming.OriginPriority,
			Summary:          fmt.Sprintf("HIGHER_LEVEL_WINS: remote L%d (%s) beat local L%d (%s)", incoming.OriginLevel, incoming.OriginNode, localMeta.LastOriginLevel, localMeta.LastOriginNode),
		}
	}
	return ResolutionResult{
		ConflictDetected: true,
		Action:           ActionKeepLocal,
		FinalData:        cloneMap(localData),
		UpdatedColStamps: localMeta.ColStamps,
		WinnerHLC:        localMeta.LastHLC,
		WinnerOrigin:     localMeta.LastOriginNode,
		WinnerLevel:      localMeta.LastOriginLevel,
		WinnerPriority:   localMeta.LastOriginPriority,
		Summary:          fmt.Sprintf("HIGHER_LEVEL_WINS: local L%d (%s) beat remote L%d (%s)", localMeta.LastOriginLevel, localMeta.LastOriginNode, incoming.OriginLevel, incoming.OriginNode),
	}
}

// --- 3. LOWER_LEVEL_WINS Resolver (Station L2 > Branch L1 > Group L0) ---

type LowerLevelWinsResolver struct{}

func (r *LowerLevelWinsResolver) Name() rules.ConflictStrategy { return rules.ConflictLowerLevelWins }

func (r *LowerLevelWinsResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	if res, handled := nonConflictAcceptLean(localMeta, incoming); handled {
		return res
	}
	// Larger level number = closer to field/edge (Station=2 beats Branch=1 beats Group=0).
	remoteWins := false
	if incoming.OriginLevel > localMeta.LastOriginLevel {
		remoteWins = true
	} else if incoming.OriginLevel == localMeta.LastOriginLevel {
		remoteWins = compareHLCTieBreak(incoming.HLC, incoming.OriginNode, localMeta.LastHLC, localMeta.LastOriginNode) > 0
	}

	if remoteWins {
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionApplyRemote,
			FinalData:        cloneMap(incoming.AfterData),
			UpdatedColStamps: leanTombstoneStamps(incoming.Op, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
			WinnerHLC:        incoming.HLC,
			WinnerOrigin:     incoming.OriginNode,
			WinnerLevel:      incoming.OriginLevel,
			WinnerPriority:   incoming.OriginPriority,
			Summary:          fmt.Sprintf("LOWER_LEVEL_WINS: remote L%d (%s) beat local L%d (%s)", incoming.OriginLevel, incoming.OriginNode, localMeta.LastOriginLevel, localMeta.LastOriginNode),
		}
	}
	return ResolutionResult{
		ConflictDetected: true,
		Action:           ActionKeepLocal,
		FinalData:        cloneMap(localData),
		UpdatedColStamps: localMeta.ColStamps,
		WinnerHLC:        localMeta.LastHLC,
		WinnerOrigin:     localMeta.LastOriginNode,
		WinnerLevel:      localMeta.LastOriginLevel,
		WinnerPriority:   localMeta.LastOriginPriority,
		Summary:          fmt.Sprintf("LOWER_LEVEL_WINS: local L%d (%s) beat remote L%d (%s)", localMeta.LastOriginLevel, localMeta.LastOriginNode, incoming.OriginLevel, incoming.OriginNode),
	}
}

// --- 4. FIELD_MERGE Resolver (LWW-Element-Map CRDT per column) ---

type FieldMergeResolver struct{}

func (r *FieldMergeResolver) Name() rules.ConflictStrategy { return rules.ConflictFieldMerge }

func (r *FieldMergeResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	// Fresh row with no prior metadata:
	// - If no brownfield local row exists, accept cleanly with ChangedCols-aware stamps.
	// - If a pre-existing brownfield local row exists on an UPDATE, merge only touched columns
	//   onto localData so untouched pre-existing columns are preserved instead of clobbered.
	if localMeta == nil || localMeta.LastHLC.IsZero() {
		if localData != nil && incoming.Op == "UPDATE" && incoming.AfterData != nil {
			touched := inferTouchedColumns(incoming)
			merged := cloneMap(localData)
			stamps := make(map[string]ColStamp, len(merged)+len(incoming.AfterData))
			for k := range merged {
				stamps[k] = ColStamp{HLC: incoming.BaseHLC, OriginNode: incoming.OriginNode, OriginLevel: incoming.OriginLevel}
			}
			for col, val := range incoming.AfterData {
				if touched[col] {
					merged[col] = val
					stamps[col] = ColStamp{HLC: incoming.HLC, OriginNode: incoming.OriginNode, OriginLevel: incoming.OriginLevel}
				} else if _, exists := merged[col]; !exists {
					merged[col] = val
					stamps[col] = ColStamp{HLC: incoming.BaseHLC, OriginNode: incoming.OriginNode, OriginLevel: incoming.OriginLevel}
				}
			}
			return ResolutionResult{
				ConflictDetected: false,
				Action:           ActionApplyMerged,
				FinalData:        merged,
				UpdatedColStamps: stamps,
				WinnerHLC:        incoming.HLC,
				WinnerOrigin:     incoming.OriginNode,
				WinnerLevel:      incoming.OriginLevel,
				WinnerPriority:   incoming.OriginPriority,
				Summary:          "FIELD_MERGE: merged touched columns onto brownfield local row",
			}
		}
		res, _ := nonConflictAccept(localMeta, incoming)
		return res
	}
	// DELETE / tombstone conflicts fall back to HLC_LWW:
	// - When a non-delete event resurrects a tombstoned row (localData == nil), preserve per-column stamps
	//   AND carry forward the delete HLC watermark so older pre-delete concurrent updates cannot retroactively merge.
	// - Symmetrically, when a concurrent DELETE/REVOKE_DELETE loses to a higher-HLC live row (ActionKeepLocal),
	//   raise any column stamp older than incoming.HLC to incoming.HLC so 3+ node out-of-order deliveries converge identically!
	if incoming.Op == "DELETE" || incoming.Op == "REVOKE_DELETE" || localData == nil || incoming.AfterData == nil {
		res := (&HLCLWWResolver{}).Resolve(localData, localMeta, incoming)
		if res.Action == ActionApplyRemote && incoming.Op != "DELETE" && incoming.Op != "REVOKE_DELETE" && incoming.AfterData != nil {
			res.UpdatedColStamps = applyTombstoneState(
				buildIncomingColStamps(incoming),
				incoming.Op, incoming.HLC, incoming.OriginNode, incoming.OriginLevel,
			)
			if localMeta != nil && localMeta.ColStamps != nil {
				if delStamp, hadDel := localMeta.ColStamps[DeletedMetaSentinel]; hadDel && !delStamp.HLC.IsZero() {
					for col, cs := range res.UpdatedColStamps {
						if compareHLCTieBreak(delStamp.HLC, delStamp.OriginNode, cs.HLC, cs.OriginNode) > 0 {
							res.UpdatedColStamps[col] = delStamp
						}
					}
				}
			}
		} else if res.Action == ActionKeepLocal && (incoming.Op == "DELETE" || incoming.Op == "REVOKE_DELETE") && localData != nil && !incoming.HLC.IsZero() {
			delStamp := ColStamp{HLC: incoming.HLC, OriginNode: incoming.OriginNode, OriginLevel: incoming.OriginLevel}
			updated := make(map[string]ColStamp, len(localMeta.ColStamps)+len(localData))
			for k, v := range localMeta.ColStamps {
				updated[k] = v
			}
			for col := range localData {
				cs, exists := updated[col]
				if !exists {
					cs = ColStamp{HLC: localMeta.LastHLC, OriginNode: localMeta.LastOriginNode, OriginLevel: localMeta.LastOriginLevel}
				}
				if compareHLCTieBreak(delStamp.HLC, delStamp.OriginNode, cs.HLC, cs.OriginNode) > 0 {
					updated[col] = delStamp
				} else {
					updated[col] = cs
				}
			}
			delete(updated, DeletedMetaSentinel)
			res.UpdatedColStamps = updated
		}
		return res
	}

	concurrent := DetectConcurrent(localMeta, incoming)

	// CRITICAL CRDT INVARIANT:
	// Even when !concurrent (e.g., node B sends a second sequential edit after an earlier merge
	// with node A where WinnerOrigin stayed B), NEVER overwrite the entire row with incoming.AfterData!
	// Always perform per-column LWW-Element-Map merge against ColStamps so locally merged columns
	// from other nodes are NEVER silently reverted.
	merged := cloneMap(localData)
	updatedStamps := make(map[string]ColStamp, len(localMeta.ColStamps)+len(localData)+len(incoming.AfterData))
	for k, v := range localMeta.ColStamps {
		updatedStamps[k] = v
	}
	// Backfill missing column stamps from pre-existing row-level LastHLC BEFORE applying incoming edits
	// so migrating from a lean row-level strategy (e.g. HLC_LWW) to FIELD_MERGE pins untouched columns
	// at the old baseline HLC instead of ratcheting them up to incoming.HLC!
	if !localMeta.LastHLC.IsZero() {
		baseStamp := ColStamp{
			HLC:         localMeta.LastHLC,
			OriginNode:  localMeta.LastOriginNode,
			OriginLevel: localMeta.LastOriginLevel,
		}
		for col := range merged {
			if _, ok := updatedStamps[col]; !ok {
				updatedStamps[col] = baseStamp
			}
		}
	}

	// Determine which columns were actually touched by incoming (using ChangedCols or BeforeData/AfterData diff).
	touched := inferTouchedColumns(incoming)

	remoteColsApplied := 0
	for col, remoteVal := range incoming.AfterData {
		if !touched[col] {
			// Populate missing column if local row didn't have it yet, without bumping its stamp above BaseHLC.
			if _, exists := merged[col]; !exists {
				merged[col] = remoteVal
				if _, hasStamp := updatedStamps[col]; !hasStamp {
					updatedStamps[col] = ColStamp{
						HLC:         incoming.BaseHLC,
						OriginNode:  incoming.OriginNode,
						OriginLevel: incoming.OriginLevel,
					}
				}
				remoteColsApplied++
			}
			continue
		}
		localStamp, hasStamp := updatedStamps[col]
		if !hasStamp && localMeta != nil && !localMeta.LastHLC.IsZero() {
			if _, exists := merged[col]; exists {
				// Fallback to row-level LastHLC when a table migrated from a lean row-level strategy (e.g. HLC_LWW) to FIELD_MERGE.
				localStamp = ColStamp{HLC: localMeta.LastHLC, OriginNode: localMeta.LastOriginNode, OriginLevel: localMeta.LastOriginLevel}
				hasStamp = true
			}
		}
		cmp := compareHLCTieBreak(incoming.HLC, incoming.OriginNode, localStamp.HLC, localStamp.OriginNode)
		if !hasStamp || cmp > 0 || (!concurrent && cmp == 0) {
			merged[col] = remoteVal
			updatedStamps[col] = ColStamp{
				HLC:         incoming.HLC,
				OriginNode:  incoming.OriginNode,
				OriginLevel: incoming.OriginLevel,
			}
			remoteColsApplied++
		}
	}

	winnerHLC := localMeta.LastHLC
	winnerOrigin := localMeta.LastOriginNode
	winnerLevel := localMeta.LastOriginLevel
	winnerPriority := localMeta.LastOriginPriority
	if compareHLCTieBreak(incoming.HLC, incoming.OriginNode, localMeta.LastHLC, localMeta.LastOriginNode) > 0 {
		winnerHLC = incoming.HLC
		winnerOrigin = incoming.OriginNode
		winnerLevel = incoming.OriginLevel
		winnerPriority = incoming.OriginPriority
	}

	if !concurrent && remoteColsApplied == 0 {
		if hlc.Compare(incoming.HLC, localMeta.LastHLC) < 0 {
			return ResolutionResult{
				ConflictDetected: false,
				Action:           ActionKeepLocal,
				FinalData:        nil,
				UpdatedColStamps: localMeta.ColStamps,
				WinnerHLC:        localMeta.LastHLC,
				WinnerOrigin:     localMeta.LastOriginNode,
				WinnerLevel:      localMeta.LastOriginLevel,
				WinnerPriority:   localMeta.LastOriginPriority,
				Summary:          "stale event ignored (older HLC)",
			}
		}
		delete(updatedStamps, DeletedMetaSentinel)
		return ResolutionResult{
			ConflictDetected: false,
			Action:           ActionKeepLocal,
			FinalData:        cloneMap(localData),
			UpdatedColStamps: updatedStamps,
			WinnerHLC:        winnerHLC,
			WinnerOrigin:     winnerOrigin,
			WinnerLevel:      winnerLevel,
			WinnerPriority:   winnerPriority,
			Summary:          fmt.Sprintf("FIELD_MERGE: no-op UPDATE from %s changed 0 visible columns", incoming.OriginNode),
		}
	}

	delete(updatedStamps, DeletedMetaSentinel)
	if concurrent && remoteColsApplied == 0 {
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionKeepLocal,
			FinalData:        cloneMap(localData),
			UpdatedColStamps: updatedStamps,
			WinnerHLC:        winnerHLC,
			WinnerOrigin:     winnerOrigin,
			WinnerLevel:      winnerLevel,
			WinnerPriority:   winnerPriority,
			Summary:          fmt.Sprintf("FIELD_MERGE: local columns beat all incoming columns from %s", incoming.OriginNode),
		}
	}

	action := ActionApplyMerged
	summary := fmt.Sprintf("FIELD_MERGE: merged %d remote columns from %s with local state from %s", remoteColsApplied, incoming.OriginNode, localMeta.LastOriginNode)
	if !concurrent {
		summary = fmt.Sprintf("FIELD_MERGE: causal column-safe apply (%d columns from %s)", remoteColsApplied, incoming.OriginNode)
	}
	return ResolutionResult{
		ConflictDetected: concurrent,
		Action:           action,
		FinalData:        merged,
		UpdatedColStamps: updatedStamps,
		WinnerHLC:        winnerHLC,
		WinnerOrigin:     winnerOrigin,
		WinnerLevel:      winnerLevel,
		WinnerPriority:   winnerPriority,
		Summary:          summary,
	}
}

// --- 5. MANUAL_REVIEW Resolver ---

type ManualReviewResolver struct{}

func (r *ManualReviewResolver) Name() rules.ConflictStrategy { return rules.ConflictManualReview }

func (r *ManualReviewResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	// 1. Protect unmanaged brownfield local rows (no _sync_row_meta) AND pure-sink locally re-inserted
	// rows over a stale deletion tombstone (IsDeletedRowMeta(localMeta)) from silent overwrite/delete.
	if localData != nil && (localMeta == nil || localMeta.LastHLC.IsZero() || IsDeletedRowMeta(localMeta)) {
		if !rowsEqualOnSharedCols(localData, incoming.AfterData, incoming.Op) {
			var stamps map[string]ColStamp
			var winHLC hlc.Timestamp
			var winOrigin string
			var winLevel, winPriority int
			if localMeta != nil {
				winHLC = localMeta.LastHLC
				winOrigin = localMeta.LastOriginNode
				winLevel = localMeta.LastOriginLevel
				winPriority = localMeta.LastOriginPriority
				if len(localMeta.ColStamps) > 0 {
					stamps = make(map[string]ColStamp, len(localMeta.ColStamps))
					for k, v := range localMeta.ColStamps {
						if k != DeletedMetaSentinel {
							stamps[k] = v
						}
					}
				}
			}
			return ResolutionResult{
				ConflictDetected: true,
				Action:           ActionQueueManual,
				FinalData:        cloneMap(localData),
				UpdatedColStamps: stamps,
				WinnerHLC:        winHLC,
				WinnerOrigin:     winOrigin,
				WinnerLevel:      winLevel,
				WinnerPriority:   winPriority,
				Summary:          fmt.Sprintf("MANUAL_REVIEW: queued conflict protecting local row against remote %s (%s)", incoming.Op, incoming.OriginNode),
			}
		}
	}
	// 2. Protect pure-sink local target deletion against incoming UPDATE resurrection.
	if localData == nil && localMeta != nil && !localMeta.LastHLC.IsZero() && !IsDeletedRowMeta(localMeta) && incoming.Op == "UPDATE" {
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionQueueManual,
			FinalData:        nil,
			UpdatedColStamps: localMeta.ColStamps,
			WinnerHLC:        localMeta.LastHLC,
			WinnerOrigin:     localMeta.LastOriginNode,
			WinnerLevel:      localMeta.LastOriginLevel,
			WinnerPriority:   localMeta.LastOriginPriority,
			Summary:          fmt.Sprintf("MANUAL_REVIEW: local target row was deleted; queued remote UPDATE from %s for review", incoming.OriginNode),
		}
	}
	// 3. Protect pure-sink uncaptured local edits when BeforeData diverges from live localData.
	if localData != nil && len(incoming.BeforeData) > 0 && (incoming.Op == "UPDATE" || incoming.Op == "DELETE") {
		for col, beforeVal := range incoming.BeforeData {
			localVal, exists := localData[col]
			if !exists {
				continue
			}
			if !targetWinsValuesEqual(localVal, beforeVal) {
				var stamps map[string]ColStamp
				var winHLC hlc.Timestamp
				var winOrigin string
				var winLevel, winPriority int
				if localMeta != nil {
					stamps = localMeta.ColStamps
					winHLC = localMeta.LastHLC
					winOrigin = localMeta.LastOriginNode
					winLevel = localMeta.LastOriginLevel
					winPriority = localMeta.LastOriginPriority
				}
				return ResolutionResult{
					ConflictDetected: true,
					Action:           ActionQueueManual,
					FinalData:        cloneMap(localData),
					UpdatedColStamps: stamps,
					WinnerHLC:        winHLC,
					WinnerOrigin:     winOrigin,
					WinnerLevel:      winLevel,
					WinnerPriority:   winPriority,
					Summary:          fmt.Sprintf("MANUAL_REVIEW: local row diverged on column %q; queued remote %s from %s for review", col, incoming.Op, incoming.OriginNode),
				}
			}
		}
	}
	if res, handled := nonConflictAcceptLean(localMeta, incoming); handled {
		return res
	}
	return ResolutionResult{
		ConflictDetected: true,
		Action:           ActionQueueManual,
		FinalData:        cloneMap(localData),
		UpdatedColStamps: localMeta.ColStamps,
		WinnerHLC:        localMeta.LastHLC,
		WinnerOrigin:     localMeta.LastOriginNode,
		WinnerLevel:      localMeta.LastOriginLevel,
		WinnerPriority:   localMeta.LastOriginPriority,
		Summary:          fmt.Sprintf("MANUAL_REVIEW: queued conflict between local %s and remote %s for operator resolution", localMeta.LastOriginNode, incoming.OriginNode),
	}
}

func rowsEqualOnSharedCols(localData, remoteData map[string]any, op string) bool {
	if op == "DELETE" || op == "REVOKE_DELETE" || remoteData == nil {
		return false
	}
	for col, rVal := range remoteData {
		lVal, exists := localData[col]
		if !exists {
			continue
		}
		if !targetWinsValuesEqual(lVal, rVal) {
			return false
		}
	}
	return true
}

// --- 6. NODE_PRIORITY_WINS Resolver (Graph-native total order: higher Node.Priority wins, tie-break by HLC) ---

type NodePriorityWinsResolver struct{}

func (r *NodePriorityWinsResolver) Name() rules.ConflictStrategy {
	return rules.ConflictNodePriorityWins
}

func (r *NodePriorityWinsResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	if res, handled := nonConflictAcceptLean(localMeta, incoming); handled {
		return res
	}
	remoteWins := false
	if incoming.OriginPriority > localMeta.LastOriginPriority {
		remoteWins = true
	} else if incoming.OriginPriority == localMeta.LastOriginPriority {
		remoteWins = compareHLCTieBreak(incoming.HLC, incoming.OriginNode, localMeta.LastHLC, localMeta.LastOriginNode) > 0
	}
	if remoteWins {
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionApplyRemote,
			FinalData:        cloneMap(incoming.AfterData),
			UpdatedColStamps: leanTombstoneStamps(incoming.Op, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
			WinnerHLC:        incoming.HLC,
			WinnerOrigin:     incoming.OriginNode,
			WinnerLevel:      incoming.OriginLevel,
			WinnerPriority:   incoming.OriginPriority,
			Summary:          fmt.Sprintf("NODE_PRIORITY_WINS: remote %s (P%d) beat local %s (P%d)", incoming.OriginNode, incoming.OriginPriority, localMeta.LastOriginNode, localMeta.LastOriginPriority),
		}
	}
	return ResolutionResult{
		ConflictDetected: true,
		Action:           ActionKeepLocal,
		FinalData:        cloneMap(localData),
		UpdatedColStamps: localMeta.ColStamps,
		WinnerHLC:        localMeta.LastHLC,
		WinnerOrigin:     localMeta.LastOriginNode,
		WinnerLevel:      localMeta.LastOriginLevel,
		WinnerPriority:   localMeta.LastOriginPriority,
		Summary:          fmt.Sprintf("NODE_PRIORITY_WINS: local %s (P%d) beat remote %s (P%d)", localMeta.LastOriginNode, localMeta.LastOriginPriority, incoming.OriginNode, incoming.OriginPriority),
	}
}

// --- 7. SOURCE_WINS Resolver (Unidirectional acyclic edges: incoming source row always wins) ---

type SourceWinsResolver struct{}

func (r *SourceWinsResolver) Name() rules.ConflictStrategy { return rules.ConflictSourceWins }

func (r *SourceWinsResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	if res, handled := nonConflictAcceptLean(localMeta, incoming); handled {
		return res
	}
	return ResolutionResult{
		ConflictDetected: true,
		Action:           ActionApplyRemote,
		FinalData:        cloneMap(incoming.AfterData),
		UpdatedColStamps: leanTombstoneStamps(incoming.Op, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
		WinnerHLC:        incoming.HLC,
		WinnerOrigin:     incoming.OriginNode,
		WinnerLevel:      incoming.OriginLevel,
		WinnerPriority:   incoming.OriginPriority,
		Summary:          fmt.Sprintf("SOURCE_WINS: incoming edge event from %s overwrote local %s", incoming.OriginNode, localMeta.LastOriginNode),
	}
}

// --- 8. TARGET_WINS Resolver (Unidirectional acyclic edges: preserve local target edits on conflict) ---

type TargetWinsResolver struct{}

func (r *TargetWinsResolver) Name() rules.ConflictStrategy { return rules.ConflictTargetWins }

func (r *TargetWinsResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	// If the target table ALREADY holds a live row with no prior sync metadata (brownfield) OR with a stale
	// deletion tombstone (pure-sink local re-insert after source DELETE), TARGET_WINS MUST preserve it
	// and strip DeletedMetaSentinel so retention GC never later prunes live-row metadata!
	if localData != nil && (localMeta == nil || localMeta.LastHLC.IsZero() || IsDeletedRowMeta(localMeta)) {
		var stamps map[string]ColStamp
		var winHLC hlc.Timestamp
		var winOrigin string
		var winLevel, winPrio int
		if localMeta != nil {
			winHLC = localMeta.LastHLC
			winOrigin = localMeta.LastOriginNode
			winLevel = localMeta.LastOriginLevel
			winPrio = localMeta.LastOriginPriority
			if len(localMeta.ColStamps) > 0 {
				stamps = make(map[string]ColStamp, len(localMeta.ColStamps))
				for k, v := range localMeta.ColStamps {
					if k != DeletedMetaSentinel {
						stamps[k] = v
					}
				}
			}
		}
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionKeepLocal,
			FinalData:        cloneMap(localData),
			UpdatedColStamps: stamps,
			WinnerHLC:        winHLC,
			WinnerOrigin:     winOrigin,
			WinnerLevel:      winLevel,
			WinnerPriority:   winPrio,
			Summary:          fmt.Sprintf("TARGET_WINS: preserved live local target row over incoming %s", incoming.OriginNode),
		}
	}
	// On pure-sink nodes (no local CDC triggers), if the row previously synced cleanly (localMeta is live,
	// not tombstoned) yet the live target row is now missing (locally deleted on target), preserve target's
	// local deletion on incoming UPDATE rather than silently resurrecting it!
	if localData == nil && localMeta != nil && !localMeta.LastHLC.IsZero() && !IsDeletedRowMeta(localMeta) && incoming.Op == "UPDATE" {
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionKeepLocal,
			FinalData:        nil,
			UpdatedColStamps: localMeta.ColStamps,
			WinnerHLC:        localMeta.LastHLC,
			WinnerOrigin:     localMeta.LastOriginNode,
			WinnerLevel:      localMeta.LastOriginLevel,
			WinnerPriority:   localMeta.LastOriginPriority,
			Summary:          fmt.Sprintf("TARGET_WINS: preserved local target deletion over incoming UPDATE from %s", incoming.OriginNode),
		}
	}
	// On pure-sink nodes (no local CDC triggers), local edits leave localMeta untouched (LastOriginNode == source).
	// If incoming carries BeforeData (on UPDATE or DELETE) and live localData diverges from BeforeData on any
	// shared column, treat it as an uncaptured local target modification and preserve localData!
	if localData != nil && len(incoming.BeforeData) > 0 && (incoming.Op == "UPDATE" || incoming.Op == "DELETE") {
		for col, beforeVal := range incoming.BeforeData {
			if localVal, exists := localData[col]; exists && !targetWinsValuesEqual(localVal, beforeVal) {
				var winHLC hlc.Timestamp
				var winOrigin string
				var winLevel, winPrio int
				var stamps map[string]ColStamp
				if localMeta != nil {
					winHLC = localMeta.LastHLC
					winOrigin = localMeta.LastOriginNode
					winLevel = localMeta.LastOriginLevel
					winPrio = localMeta.LastOriginPriority
					stamps = localMeta.ColStamps
				}
				return ResolutionResult{
					ConflictDetected: true,
					Action:           ActionKeepLocal,
					FinalData:        cloneMap(localData),
					UpdatedColStamps: stamps,
					WinnerHLC:        winHLC,
					WinnerOrigin:     winOrigin,
					WinnerLevel:      winLevel,
					WinnerPriority:   winPrio,
					Summary:          fmt.Sprintf("TARGET_WINS: preserved locally modified target row (col %q diverged from before-image) over incoming %s", col, incoming.OriginNode),
				}
			}
		}
	}
	if res, handled := nonConflictAcceptLean(localMeta, incoming); handled {
		return res
	}
	return ResolutionResult{
		ConflictDetected: true,
		Action:           ActionKeepLocal,
		FinalData:        cloneMap(localData),
		UpdatedColStamps: localMeta.ColStamps,
		WinnerHLC:        localMeta.LastHLC,
		WinnerOrigin:     localMeta.LastOriginNode,
		WinnerLevel:      localMeta.LastOriginLevel,
		WinnerPriority:   localMeta.LastOriginPriority,
		Summary:          fmt.Sprintf("TARGET_WINS: preserved local %s over incoming %s", localMeta.LastOriginNode, incoming.OriginNode),
	}
}

func contains(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

// targetWinsValuesEqual compares column values across MySQL / PostgreSQL / SQLite / JSON wire types
// (handling nil, bool<->0/1/"true"/"false", DECIMAL trailing zeros, scientific numbers, ISO-8601/RFC3339
// timestamps, and JSON/JSONB key-order/whitespace formatting) so cross-DB pure sinks never falsely drop
// normal source updates under TARGET_WINS.
func targetWinsValuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	ca := canonicalConflictValue(a)
	cb := canonicalConflictValue(b)
	if ca == cb {
		return true
	}
	// Cross-dialect bool<->int/string equivalence (e.g. PG bool true <-> MySQL TINYINT(1) 1 <-> "true"),
	// ONLY when at least one operand is a native bool or numeric type — never equate two distinct plain VARCHAR strings ("t" vs "true", "f" vs "0")!
	if isConflictBoolOrNum(a) || isConflictBoolOrNum(b) {
		if ba, okA := parseConflictBool(ca); okA {
			if bb, okB := parseConflictBool(cb); okB {
				return ba == bb
			}
		}
	}
	// Cross-dialect timestamp equivalence (RFC3339 / PG TIMESTAMPTZ / MySQL DATETIME / Go time.Time)
	if ta, okA := parseConflictTimestamp(ca); okA {
		if tb, okB := parseConflictTimestamp(cb); okB {
			return ta.Equal(tb)
		}
	}
	// Cross-dialect JSON / JSONB equivalence (whitespace and object key order independent)
	if ja, okA := canonicalConflictJSON(a, ca); okA {
		if jb, okB := canonicalConflictJSON(b, cb); okB {
			return ja == jb
		}
	}
	return false
}

func isConflictBoolOrNum(v any) bool {
	switch v.(type) {
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, json.Number:
		return true
	default:
		return false
	}
}

func parseConflictBool(s string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "t", "1":
		return true, true
	case "false", "f", "0":
		return false, true
	default:
		return false, false
	}
}

func parseConflictTimestamp(s string) (time.Time, bool) {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) < 19 || trimmed[4] != '-' || trimmed[7] != '-' {
		return time.Time{}, false
	}
	layouts := []string{
		time.RFC3339Nano,
		"2006-01-02T15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999-07",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, trimmed); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func canonicalConflictJSON(orig any, s string) (string, bool) {
	var parsed any
	switch orig.(type) {
	case map[string]any, []any:
		parsed = orig
	default:
		trimmed := strings.TrimSpace(s)
		if len(trimmed) < 2 || (trimmed[0] != '{' && trimmed[0] != '[') {
			return "", false
		}
		dec := json.NewDecoder(strings.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&parsed); err != nil {
			return "", false
		}
		var trailing any
		if err := dec.Decode(&trailing); err != io.EOF {
			return "", false
		}
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(parsed); err != nil {
		return "", false
	}
	return strings.TrimSuffix(buf.String(), "\n"), true
}

func canonicalConflictValue(v any) string {
	switch x := v.(type) {
	case bool:
		if x {
			return "1"
		}
		return "0"
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case json.Number:
		s := x.String()
		if f, err := strconv.ParseFloat(s, 64); err == nil && (strings.ContainsAny(s, "eE")) {
			if f == float64(int64(f)) && f >= -9007199254740992 && f <= 9007199254740992 {
				return strconv.FormatInt(int64(f), 10)
			}
			return trimDecimalStr(strconv.FormatFloat(f, 'f', -1, 64))
		}
		return trimDecimalStr(s)
	case float64:
		if x == float64(int64(x)) && x >= -9007199254740992 && x <= 9007199254740992 {
			return fmt.Sprintf("%d", int64(x))
		}
		return trimDecimalStr(fmt.Sprintf("%.15g", x))
	case float32:
		f := float64(x)
		if f == float64(int64(f)) && f >= -16777216 && f <= 16777216 {
			return fmt.Sprintf("%d", int64(f))
		}
		return trimDecimalStr(fmt.Sprintf("%.7g", f))
	case int:
		return fmt.Sprintf("%d", x)
	case int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return fmt.Sprintf("%d", x)
	case []byte:
		return trimDecimalStr(string(x))
	case string:
		return trimDecimalStr(x)
	case interface{ String() string }:
		return trimDecimalStr(x.String())
	default:
		return fmt.Sprint(x)
	}
}

func trimDecimalStr(s string) string {
	dot := -1
	for i := 0; i < len(s); i++ {
		if s[i] == '.' {
			if dot >= 0 {
				return s
			}
			dot = i
		} else if i == 0 && s[i] == '-' {
			continue
		} else if s[i] < '0' || s[i] > '9' {
			return s
		}
	}
	if dot <= 0 || dot == len(s)-1 {
		return s
	}
	start := 0
	if s[0] == '-' {
		start = 1
	}
	if dot-start > 1 && s[start] == '0' {
		return s
	}
	end := len(s)
	for end > dot+1 && s[end-1] == '0' {
		end--
	}
	if end == dot+1 {
		end = dot
	}
	out := s[:end]
	if out == "-0" {
		return "0"
	}
	return out
}
