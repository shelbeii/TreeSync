package conflict

import (
	"fmt"
	"sync"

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
)

// ColStamp records the winning HLC and origin for a single column (enabling LWW-Element-Map CRDT field merges).
type ColStamp struct {
	HLC         hlc.Timestamp `json:"hlc"`
	OriginNode  string        `json:"origin_node"`
	OriginLevel int           `json:"origin_level"`
}

// RowMeta holds sidecar synchronization version metadata for a single row without altering business table schemas.
type RowMeta struct {
	TableName       string              `json:"table_name"`
	PKValue         string              `json:"pk_value"`
	LastHLC         hlc.Timestamp       `json:"last_hlc"`
	LastOriginNode  string              `json:"last_origin_node"`
	LastOriginLevel int                 `json:"last_origin_level"`
	LastEventID     string              `json:"last_event_id"`
	ColStamps       map[string]ColStamp `json:"col_stamps"`
}

// IncomingEvent carries the fields needed by a conflict resolver.
type IncomingEvent struct {
	EventID     string
	Op          string // INSERT, UPDATE, DELETE, REVOKE_DELETE
	HLC         hlc.Timestamp
	BaseHLC     hlc.Timestamp
	OriginNode  string
	OriginLevel int
	AfterData   map[string]any
	ChangedCols []string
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

func nonConflictAccept(localMeta *RowMeta, incoming IncomingEvent) (ResolutionResult, bool) {
	if localMeta == nil || localMeta.LastHLC.IsZero() {
		return ResolutionResult{
			ConflictDetected: false,
			Action:           ActionApplyRemote,
			FinalData:        cloneMap(incoming.AfterData),
			UpdatedColStamps: buildAllColStamps(incoming.AfterData, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
			WinnerHLC:        incoming.HLC,
			WinnerOrigin:     incoming.OriginNode,
			WinnerLevel:      incoming.OriginLevel,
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
			for k := range incoming.AfterData {
				if len(incoming.ChangedCols) == 0 || contains(incoming.ChangedCols, k) {
					stamps[k] = ColStamp{HLC: incoming.HLC, OriginNode: incoming.OriginNode, OriginLevel: incoming.OriginLevel}
				} else if _, ok := stamps[k]; !ok {
					stamps[k] = ColStamp{HLC: incoming.HLC, OriginNode: incoming.OriginNode, OriginLevel: incoming.OriginLevel}
				}
			}
			return ResolutionResult{
				ConflictDetected: false,
				Action:           ActionApplyRemote,
				FinalData:        cloneMap(incoming.AfterData),
				UpdatedColStamps: stamps,
				WinnerHLC:        incoming.HLC,
				WinnerOrigin:     incoming.OriginNode,
				WinnerLevel:      incoming.OriginLevel,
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
			Summary:          "stale event ignored (older HLC)",
		}, true
	}
	return ResolutionResult{}, false
}

// --- 1. HLC_LWW Resolver ---

type HLCLWWResolver struct{}

func (r *HLCLWWResolver) Name() rules.ConflictStrategy { return rules.ConflictHLCLWW }

func (r *HLCLWWResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	if res, handled := nonConflictAccept(localMeta, incoming); handled {
		return res
	}
	cmp := hlc.Compare(incoming.HLC, localMeta.LastHLC)
	if cmp > 0 {
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionApplyRemote,
			FinalData:        cloneMap(incoming.AfterData),
			UpdatedColStamps: buildAllColStamps(incoming.AfterData, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
			WinnerHLC:        incoming.HLC,
			WinnerOrigin:     incoming.OriginNode,
			WinnerLevel:      incoming.OriginLevel,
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
		Summary:          fmt.Sprintf("HLC_LWW: local %s (%s) beat remote %s (%s)", localMeta.LastOriginNode, localMeta.LastHLC, incoming.OriginNode, incoming.HLC),
	}
}

// --- 2. HIGHER_LEVEL_WINS Resolver (Group L0 > Branch L1 > Station L2) ---

type HigherLevelWinsResolver struct{}

func (r *HigherLevelWinsResolver) Name() rules.ConflictStrategy { return rules.ConflictHigherLevelWins }

func (r *HigherLevelWinsResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	if res, handled := nonConflictAccept(localMeta, incoming); handled {
		return res
	}
	// Smaller level number = higher authority (Group=0 beats Branch=1 beats Station=2).
	remoteWins := false
	if incoming.OriginLevel < localMeta.LastOriginLevel {
		remoteWins = true
	} else if incoming.OriginLevel == localMeta.LastOriginLevel {
		remoteWins = hlc.Compare(incoming.HLC, localMeta.LastHLC) > 0
	}

	if remoteWins {
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionApplyRemote,
			FinalData:        cloneMap(incoming.AfterData),
			UpdatedColStamps: buildAllColStamps(incoming.AfterData, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
			WinnerHLC:        incoming.HLC,
			WinnerOrigin:     incoming.OriginNode,
			WinnerLevel:      incoming.OriginLevel,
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
		Summary:          fmt.Sprintf("HIGHER_LEVEL_WINS: local L%d (%s) beat remote L%d (%s)", localMeta.LastOriginLevel, localMeta.LastOriginNode, incoming.OriginLevel, incoming.OriginNode),
	}
}

// --- 3. LOWER_LEVEL_WINS Resolver (Station L2 > Branch L1 > Group L0) ---

type LowerLevelWinsResolver struct{}

func (r *LowerLevelWinsResolver) Name() rules.ConflictStrategy { return rules.ConflictLowerLevelWins }

func (r *LowerLevelWinsResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	if res, handled := nonConflictAccept(localMeta, incoming); handled {
		return res
	}
	// Larger level number = closer to field/edge (Station=2 beats Branch=1 beats Group=0).
	remoteWins := false
	if incoming.OriginLevel > localMeta.LastOriginLevel {
		remoteWins = true
	} else if incoming.OriginLevel == localMeta.LastOriginLevel {
		remoteWins = hlc.Compare(incoming.HLC, localMeta.LastHLC) > 0
	}

	if remoteWins {
		return ResolutionResult{
			ConflictDetected: true,
			Action:           ActionApplyRemote,
			FinalData:        cloneMap(incoming.AfterData),
			UpdatedColStamps: buildAllColStamps(incoming.AfterData, incoming.HLC, incoming.OriginNode, incoming.OriginLevel),
			WinnerHLC:        incoming.HLC,
			WinnerOrigin:     incoming.OriginNode,
			WinnerLevel:      incoming.OriginLevel,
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
		Summary:          fmt.Sprintf("LOWER_LEVEL_WINS: local L%d (%s) beat remote L%d (%s)", localMeta.LastOriginLevel, localMeta.LastOriginNode, incoming.OriginLevel, incoming.OriginNode),
	}
}

// --- 4. FIELD_MERGE Resolver (LWW-Element-Map CRDT per column) ---

type FieldMergeResolver struct{}

func (r *FieldMergeResolver) Name() rules.ConflictStrategy { return rules.ConflictFieldMerge }

func (r *FieldMergeResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	if res, handled := nonConflictAccept(localMeta, incoming); handled {
		return res
	}
	// DELETE conflicts fall back to HLC_LWW.
	if incoming.Op == "DELETE" || incoming.Op == "REVOKE_DELETE" || localData == nil || incoming.AfterData == nil {
		return (&HLCLWWResolver{}).Resolve(localData, localMeta, incoming)
	}

	merged := cloneMap(localData)
	updatedStamps := make(map[string]ColStamp, len(localMeta.ColStamps)+len(incoming.AfterData))
	for k, v := range localMeta.ColStamps {
		updatedStamps[k] = v
	}

	// Determine which columns were actually touched by incoming.
	touched := make(map[string]bool)
	if len(incoming.ChangedCols) > 0 {
		for _, c := range incoming.ChangedCols {
			touched[c] = true
		}
	} else {
		for k := range incoming.AfterData {
			touched[k] = true
		}
	}

	remoteColsApplied := 0
	for col, remoteVal := range incoming.AfterData {
		if !touched[col] {
			continue
		}
		localStamp, hasStamp := updatedStamps[col]
		if !hasStamp || hlc.Compare(incoming.HLC, localStamp.HLC) > 0 {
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
	if hlc.Compare(incoming.HLC, localMeta.LastHLC) > 0 {
		winnerHLC = incoming.HLC
		winnerOrigin = incoming.OriginNode
		winnerLevel = incoming.OriginLevel
	}

	return ResolutionResult{
		ConflictDetected: true,
		Action:           ActionApplyMerged,
		FinalData:        merged,
		UpdatedColStamps: updatedStamps,
		WinnerHLC:        winnerHLC,
		WinnerOrigin:     winnerOrigin,
		WinnerLevel:      winnerLevel,
		Summary:          fmt.Sprintf("FIELD_MERGE: merged %d remote columns from %s with local state from %s", remoteColsApplied, incoming.OriginNode, localMeta.LastOriginNode),
	}
}

// --- 5. MANUAL_REVIEW Resolver ---

type ManualReviewResolver struct{}

func (r *ManualReviewResolver) Name() rules.ConflictStrategy { return rules.ConflictManualReview }

func (r *ManualReviewResolver) Resolve(localData map[string]any, localMeta *RowMeta, incoming IncomingEvent) ResolutionResult {
	if res, handled := nonConflictAccept(localMeta, incoming); handled {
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
		Summary:          fmt.Sprintf("MANUAL_REVIEW: queued conflict between local %s and remote %s for operator resolution", localMeta.LastOriginNode, incoming.OriginNode),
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
