package topology

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// DialDirection decouples network TCP dial direction from logical data flow direction.
type DialDirection string

const (
	DialSourceToTarget DialDirection = "source_to_target" // Source dials Target to push (and pull if bidirectional)
	DialTargetToSource DialDirection = "target_to_source" // Target dials Source to pull (penetrates firewall blocking Source->Target)
	DialMutual         DialDirection = "mutual"           // Both sides can reach each other directly
)

// EdgeSyncMode controls how and when a SyncEdge dispatches outbox events.
type EdgeSyncMode string

const (
	EdgeSyncRealtimeWS   EdgeSyncMode = "realtime_ws"   // Persistent duplex WS tunnel + periodic HTTP safety catch-up
	EdgeSyncIntervalPoll EdgeSyncMode = "interval_poll" // Periodic HTTP pull/push at edge-specific IntervalMS
	EdgeSyncCronBatch    EdgeSyncMode = "cron_batch"    // Scheduled batch drain per 5-field CronExpr
	EdgeSyncManualOnce   EdgeSyncMode = "manual_once"   // Manual trigger / on-demand sync only
)

// RelayPolicy controls whether an edge forwards events received from OTHER incoming edges.
type RelayPolicy string

const (
	RelayLocalOnly RelayPolicy = "local_only"       // Only replicate changes originated on SourceNodeID
	RelayAll       RelayPolicy = "relay_all"        // Transitive multi-hop relay (with Origin/Hops/SourceEdge loop guards)
	RelayFromEdges RelayPolicy = "relay_from_edges" // Relay only events arriving via RelayFromEdgeIDs
)

// EdgeInitMode controls initial cursor placement / bootstrap behavior when an edge is newly published.
type EdgeInitMode string

const (
	EdgeInitFromNow        EdgeInitMode = "from_now"         // Start from current outbox watermark (incremental only)
	EdgeInitSnapshotAndCDC EdgeInitMode = "snapshot_and_cdc" // Prompt / run snapshot bootstrap + seamless CDC catch-up
)

// NodePosition stores persisted 2D canvas coordinates for the visual topology editor.
type NodePosition struct {
	X float64 `json:"x" yaml:"x"`
	Y float64 `json:"y" yaml:"y"`
}

// SubgraphGroup represents a logical/visual business domain grouping on the canvas.
type SubgraphGroup struct {
	ID           string `json:"id" yaml:"id"`
	Name         string `json:"name" yaml:"name"`
	Color        string `json:"color,omitempty" yaml:"color,omitempty"`
	Description  string `json:"description,omitempty" yaml:"description,omitempty"`
	AutoDetected bool   `json:"auto_detected,omitempty" yaml:"-"`
}

// GraphNode represents a standalone database node on the free-form topology canvas.
type GraphNode struct {
	ID             string       `json:"id" yaml:"id"`
	Name           string       `json:"name" yaml:"name"`
	Kind           string       `json:"kind,omitempty" yaml:"kind,omitempty"` // "rdbms" (default), reserved: "source_only", "sink_only"
	Role           string       `json:"role,omitempty" yaml:"role,omitempty"` // Display tag: "primary", "replica", "warehouse", "group", "branch", "station"
	Priority       int          `json:"priority" yaml:"priority"`             // Higher value = higher authority for NODE_PRIORITY_WINS
	NetworkZone    string       `json:"network_zone,omitempty" yaml:"network_zone,omitempty"`
	Endpoint       string       `json:"endpoint" yaml:"endpoint"`
	DB             DBConfig     `json:"db" yaml:"db"`
	Online         bool         `json:"online" yaml:"online"`
	GroupID        string       `json:"group_id,omitempty" yaml:"group_id,omitempty"`
	Position       NodePosition `json:"position" yaml:"position"`
	Tags           []string     `json:"tags,omitempty" yaml:"tags,omitempty"`
	BizCodes       []string     `json:"biz_codes,omitempty" yaml:"biz_codes,omitempty"`
	LegacyParentID string       `json:"legacy_parent_id,omitempty" yaml:"legacy_parent_id,omitempty"`
	LegacyLevel    int          `json:"legacy_level,omitempty" yaml:"legacy_level,omitempty"`
}

// SyncEdge represents a directed (or bidirectional) synchronization contract between two nodes.
type SyncEdge struct {
	ID                   string        `json:"id" yaml:"id"`
	Name                 string        `json:"name,omitempty" yaml:"name,omitempty"`
	SourceNodeID         string        `json:"source_node_id" yaml:"source_node_id"`
	TargetNodeID         string        `json:"target_node_id" yaml:"target_node_id"`
	Bidirectional        bool          `json:"bidirectional" yaml:"bidirectional"`
	Enabled              bool          `json:"enabled" yaml:"enabled"`
	DialDirection        DialDirection `json:"dial_direction" yaml:"dial_direction"`
	TransportMode        TransportMode `json:"transport_mode" yaml:"transport_mode"`
	Bastion              BastionConfig `json:"bastion,omitempty" yaml:"bastion,omitempty"`
	SyncMode             EdgeSyncMode  `json:"sync_mode" yaml:"sync_mode"`
	IntervalMS           int           `json:"interval_ms,omitempty" yaml:"interval_ms,omitempty"`
	CronExpr             string        `json:"cron_expr,omitempty" yaml:"cron_expr,omitempty"`
	RelayPolicy          RelayPolicy   `json:"relay_policy" yaml:"relay_policy"`
	RelayFromEdgeIDs     []string      `json:"relay_from_edge_ids,omitempty" yaml:"relay_from_edge_ids,omitempty"`
	TemplateID           string        `json:"template_id,omitempty" yaml:"template_id,omitempty"`
	MaxLagRetentionHours int           `json:"max_lag_retention_hours,omitempty" yaml:"max_lag_retention_hours,omitempty"`
	FailoverEdgeIDs      []string      `json:"failover_edge_ids,omitempty" yaml:"failover_edge_ids,omitempty"`
	InitMode             EdgeInitMode  `json:"init_mode,omitempty" yaml:"init_mode,omitempty"`
	SourceHandle         string        `json:"source_handle,omitempty" yaml:"source_handle,omitempty"`
	TargetHandle         string        `json:"target_handle,omitempty" yaml:"target_handle,omitempty"`
	Description          string        `json:"description,omitempty" yaml:"description,omitempty"`
}

// DirectedEdgeView presents an edge from the perspective of a concrete data-flow direction (FromNodeID -> ToNodeID).
// A unidirectional edge produces 1 view (Source -> Target); a bidirectional edge produces 2 views (forward & reverse).
type DirectedEdgeView struct {
	Edge       *SyncEdge
	FromNodeID string
	ToNodeID   string
	Reverse    bool
}

// ZonePolicy optionally defines reachability rules between NetworkZones in graph mode.
type ZonePolicy struct {
	FromZone       string `json:"from_zone" yaml:"from_zone"`
	ToZone         string `json:"to_zone" yaml:"to_zone"`
	Allowed        bool   `json:"allowed" yaml:"allowed"`
	RequireBastion bool   `json:"require_bastion,omitempty" yaml:"require_bastion,omitempty"`
	Reason         string `json:"reason,omitempty" yaml:"reason,omitempty"`
}

// GraphTopology models an arbitrary directed multigraph with zero, one, or multiple disconnected subgraphs.
type GraphTopology struct {
	Version            int64                     `json:"version" yaml:"version"`
	ControlPlaneNodeID string                    `json:"control_plane_node_id,omitempty" yaml:"control_plane_node_id,omitempty"`
	Nodes              map[string]*GraphNode     `json:"nodes" yaml:"nodes"`
	Edges              map[string]*SyncEdge      `json:"edges" yaml:"edges"`
	Groups             map[string]*SubgraphGroup `json:"groups,omitempty" yaml:"groups,omitempty"`
	ZonePolicies       []ZonePolicy              `json:"zone_policies,omitempty" yaml:"zone_policies,omitempty"`

	indexMu          sync.RWMutex
	indexesBuilt     bool
	logicalOutByNode map[string][]DirectedEdgeView
	logicalInByNode  map[string][]DirectedEdgeView
	allEdgesByNode   map[string][]*SyncEdge
	bizCodeIndex     map[string]string
	components       [][]string
}

// ValidateEdgeID ensures edge IDs cannot corrupt checkpoint keys, URL paths, or HMAC canonical strings,
// including rejecting leading or trailing whitespace.
func ValidateEdgeID(id string) error {
	if strings.TrimSpace(id) == "" {
		return errors.New("graph edge id cannot be empty")
	}
	if strings.ContainsAny(id, "/|\\:?#&% \t\r\n") {
		return fmt.Errorf("graph edge id %q contains forbidden characters ('/', '|', '\\', ':', '?', '#', '&', '%%', or whitespace)", id)
	}
	return nil
}

// Normalize fills sensible defaults on a GraphNode.
func (n *GraphNode) Normalize() {
	if n == nil {
		return
	}
	n.ID = strings.TrimSpace(n.ID)
	n.Name = strings.TrimSpace(n.Name)
	n.Kind = strings.TrimSpace(n.Kind)
	n.Role = strings.TrimSpace(n.Role)
	n.NetworkZone = strings.TrimSpace(n.NetworkZone)
	n.Endpoint = strings.TrimSpace(n.Endpoint)
	n.GroupID = strings.TrimSpace(n.GroupID)
	n.LegacyParentID = strings.TrimSpace(n.LegacyParentID)
	if n.Name == "" {
		n.Name = n.ID
	}
	if n.Kind == "" {
		n.Kind = "rdbms"
	}
	if n.Role == "" {
		n.Role = "node"
	}
	if n.DB.CaptureMode == "" {
		n.DB.CaptureMode = CaptureTriggerOutbox
	}
	n.BizCodes = NormalizeBizCodes(n.BizCodes)
}

// Clone returns a deep copy of GraphNode.
func (n *GraphNode) Clone() *GraphNode {
	if n == nil {
		return nil
	}
	cp := *n
	if len(n.Tags) > 0 {
		cp.Tags = append([]string(nil), n.Tags...)
	} else {
		cp.Tags = nil
	}
	cp.BizCodes = NormalizeBizCodes(n.BizCodes)
	return &cp
}

// ToLegacyNode converts a GraphNode to a legacy *Node structure for transport/telemetry interoperability.
func (n *GraphNode) ToLegacyNode() *Node {
	if n == nil {
		return nil
	}
	return &Node{
		ID:            n.ID,
		Name:          n.Name,
		Role:          n.Role,
		ParentID:      n.LegacyParentID,
		Level:         n.LegacyLevel,
		Endpoint:      n.Endpoint,
		TransportMode: TransportDirectPushPull,
		DB:            n.DB,
		Online:        n.Online,
		Tags:          append([]string(nil), n.Tags...),
		BizCodes:      NormalizeBizCodes(n.BizCodes),
	}
}

// Normalize fills sensible defaults on a SyncEdge.
func (e *SyncEdge) Normalize() {
	if e == nil {
		return
	}
	e.ID = strings.TrimSpace(e.ID)
	e.Name = strings.TrimSpace(e.Name)
	e.SourceNodeID = strings.TrimSpace(e.SourceNodeID)
	e.TargetNodeID = strings.TrimSpace(e.TargetNodeID)
	e.TemplateID = strings.TrimSpace(e.TemplateID)
	e.CronExpr = strings.TrimSpace(e.CronExpr)
	e.SourceHandle = strings.TrimSpace(e.SourceHandle)
	e.TargetHandle = strings.TrimSpace(e.TargetHandle)
	e.Description = strings.TrimSpace(e.Description)
	e.Bastion.Host = strings.TrimSpace(e.Bastion.Host)
	e.Bastion.Username = strings.TrimSpace(e.Bastion.Username)
	if e.DialDirection == "" {
		e.DialDirection = DialSourceToTarget
	}
	if e.TransportMode == "" {
		if e.SyncMode == EdgeSyncRealtimeWS {
			e.TransportMode = TransportReverseWSTunnel
		} else {
			e.TransportMode = TransportDirectPushPull
		}
	}
	if e.SyncMode == "" {
		if e.TransportMode == TransportReverseWSTunnel {
			e.SyncMode = EdgeSyncRealtimeWS
		} else {
			e.SyncMode = EdgeSyncIntervalPoll
		}
	}
	if e.SyncMode == EdgeSyncIntervalPoll && e.IntervalMS <= 0 {
		e.IntervalMS = 1500
	}
	if e.RelayPolicy == "" {
		e.RelayPolicy = RelayAll
	}
	if e.InitMode == "" {
		e.InitMode = EdgeInitFromNow
	}
	if len(e.RelayFromEdgeIDs) > 0 {
		e.RelayFromEdgeIDs = NormalizeBizCodes(e.RelayFromEdgeIDs)
	}
	if len(e.FailoverEdgeIDs) > 0 {
		e.FailoverEdgeIDs = NormalizeBizCodes(e.FailoverEdgeIDs)
	}
}

// Clone returns a deep copy of SyncEdge.
func (e *SyncEdge) Clone() *SyncEdge {
	if e == nil {
		return nil
	}
	cp := *e
	if len(e.RelayFromEdgeIDs) > 0 {
		cp.RelayFromEdgeIDs = append([]string(nil), e.RelayFromEdgeIDs...)
	} else {
		cp.RelayFromEdgeIDs = nil
	}
	if len(e.FailoverEdgeIDs) > 0 {
		cp.FailoverEdgeIDs = append([]string(nil), e.FailoverEdgeIDs...)
	} else {
		cp.FailoverEdgeIDs = nil
	}
	return &cp
}

// NewGraphTopology builds and validates a GraphTopology from slices of nodes, edges, groups, and zone policies.
func NewGraphTopology(version int64, nodes []*GraphNode, edges []*SyncEdge, groups []*SubgraphGroup, zonePolicies []ZonePolicy) (*GraphTopology, error) {
	g := &GraphTopology{
		Version:      version,
		Nodes:        make(map[string]*GraphNode, len(nodes)),
		Edges:        make(map[string]*SyncEdge, len(edges)),
		Groups:       make(map[string]*SubgraphGroup, len(groups)),
		ZonePolicies: append([]ZonePolicy(nil), zonePolicies...),
	}
	for _, n := range nodes {
		if n == nil {
			return nil, errors.New("graph node cannot be nil")
		}
		if err := ValidateNodeID(n.ID); err != nil {
			return nil, err
		}
		cp := n.Clone()
		cp.Normalize()
		if _, dup := g.Nodes[cp.ID]; dup {
			return nil, fmt.Errorf("duplicate graph node id: %s", cp.ID)
		}
		g.Nodes[cp.ID] = cp
	}
	for _, e := range edges {
		if e == nil {
			return nil, errors.New("graph edge cannot be nil")
		}
		if err := ValidateEdgeID(e.ID); err != nil {
			return nil, err
		}
		cp := e.Clone()
		cp.Normalize()
		if _, dup := g.Edges[cp.ID]; dup {
			return nil, fmt.Errorf("duplicate graph edge id: %s", cp.ID)
		}
		g.Edges[cp.ID] = cp
	}
	for _, grp := range groups {
		if grp == nil || strings.TrimSpace(grp.ID) == "" {
			continue
		}
		cp := *grp
		cp.ID = strings.TrimSpace(cp.ID)
		cp.Name = strings.TrimSpace(cp.Name)
		g.Groups[cp.ID] = &cp
	}
	if err := g.Recompute(); err != nil {
		return nil, err
	}
	return g, nil
}

// Clone returns a deep copy of GraphTopology with rebuilt indexes.
func (g *GraphTopology) Clone() *GraphTopology {
	if g == nil {
		return nil
	}
	cp := &GraphTopology{
		Version:            g.Version,
		ControlPlaneNodeID: g.ControlPlaneNodeID,
		Nodes:              make(map[string]*GraphNode, len(g.Nodes)),
		Edges:              make(map[string]*SyncEdge, len(g.Edges)),
		Groups:             make(map[string]*SubgraphGroup, len(g.Groups)),
		ZonePolicies:       append([]ZonePolicy(nil), g.ZonePolicies...),
	}
	for id, n := range g.Nodes {
		cp.Nodes[id] = n.Clone()
	}
	for id, e := range g.Edges {
		cp.Edges[id] = e.Clone()
	}
	for id, grp := range g.Groups {
		if grp != nil {
			gc := *grp
			cp.Groups[id] = &gc
		}
	}
	cp.rebuildIndexes()
	return cp
}

// Recompute validates node/edge references, forbids self-loops, normalizes defaults, and rebuilds adjacency & WCC indexes.
func (g *GraphTopology) Recompute() error {
	if g == nil {
		return nil
	}
	if g.Nodes == nil {
		g.Nodes = make(map[string]*GraphNode)
	}
	if g.Edges == nil {
		g.Edges = make(map[string]*SyncEdge)
	}
	for id, n := range g.Nodes {
		if n == nil {
			return fmt.Errorf("graph node %q is nil", id)
		}
		if err := ValidateNodeID(n.ID); err != nil {
			return err
		}
		n.Normalize()
		if n.ID != id {
			return fmt.Errorf("graph node map key %q mismatches node.id %q", id, n.ID)
		}
	}
	for id, e := range g.Edges {
		if e == nil {
			return fmt.Errorf("graph edge %q is nil", id)
		}
		if err := ValidateEdgeID(e.ID); err != nil {
			return err
		}
		e.Normalize()
		if e.ID != id {
			return fmt.Errorf("graph edge map key %q mismatches edge.id %q", id, e.ID)
		}
		if e.SourceNodeID == e.TargetNodeID {
			return fmt.Errorf("graph edge %q cannot be a self-loop on node %q", e.ID, e.SourceNodeID)
		}
		if _, ok := g.Nodes[e.SourceNodeID]; !ok {
			return fmt.Errorf("graph edge %q references missing source node %q", e.ID, e.SourceNodeID)
		}
		if _, ok := g.Nodes[e.TargetNodeID]; !ok {
			return fmt.Errorf("graph edge %q references missing target node %q", e.ID, e.TargetNodeID)
		}
		switch e.DialDirection {
		case DialSourceToTarget, DialTargetToSource, DialMutual:
		default:
			return fmt.Errorf("graph edge %q has invalid dial_direction %q", e.ID, e.DialDirection)
		}
		switch e.SyncMode {
		case EdgeSyncRealtimeWS, EdgeSyncIntervalPoll, EdgeSyncCronBatch, EdgeSyncManualOnce:
		default:
			return fmt.Errorf("graph edge %q has invalid sync_mode %q", e.ID, e.SyncMode)
		}
		switch e.RelayPolicy {
		case RelayLocalOnly, RelayAll, RelayFromEdges:
		default:
			return fmt.Errorf("graph edge %q has invalid relay_policy %q", e.ID, e.RelayPolicy)
		}
		switch e.TransportMode {
		case TransportDirectPushPull, TransportReverseWSTunnel, TransportSSHBastion, TransportParentPullPush:
		default:
			return fmt.Errorf("graph edge %q has invalid transport_mode %q", e.ID, e.TransportMode)
		}
		switch e.InitMode {
		case EdgeInitFromNow, EdgeInitSnapshotAndCDC:
		default:
			return fmt.Errorf("graph edge %q has invalid init_mode %q", e.ID, e.InitMode)
		}
		if e.SyncMode == EdgeSyncCronBatch {
			if err := ValidateCronExpr(e.CronExpr); err != nil {
				return fmt.Errorf("graph edge %q invalid cron_expr %q: %w", e.ID, e.CronExpr, err)
			}
		}
	}
	for i := range g.ZonePolicies {
		g.ZonePolicies[i].FromZone = strings.TrimSpace(g.ZonePolicies[i].FromZone)
		g.ZonePolicies[i].ToZone = strings.TrimSpace(g.ZonePolicies[i].ToZone)
		g.ZonePolicies[i].Reason = strings.TrimSpace(g.ZonePolicies[i].Reason)
	}
	g.indexMu.Lock()
	g.rebuildIndexesLocked()
	g.indexMu.Unlock()
	return nil
}

func (g *GraphTopology) ensureIndexes() {
	g.indexMu.RLock()
	built := g.indexesBuilt
	g.indexMu.RUnlock()
	if built {
		return
	}
	g.indexMu.Lock()
	if !g.indexesBuilt {
		g.rebuildIndexesLocked()
	}
	g.indexMu.Unlock()
}

func (g *GraphTopology) rebuildIndexes() {
	g.indexMu.Lock()
	g.rebuildIndexesLocked()
	g.indexMu.Unlock()
}

func (g *GraphTopology) rebuildIndexesLocked() {
	g.logicalOutByNode = make(map[string][]DirectedEdgeView, len(g.Nodes))
	g.logicalInByNode = make(map[string][]DirectedEdgeView, len(g.Nodes))
	g.allEdgesByNode = make(map[string][]*SyncEdge, len(g.Nodes))
	g.bizCodeIndex = make(map[string]string)

	nodeIDs := make([]string, 0, len(g.Nodes))
	for id, n := range g.Nodes {
		if n == nil {
			continue
		}
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)
	for _, id := range nodeIDs {
		n := g.Nodes[id]
		for _, code := range NormalizeBizCodes(n.BizCodes) {
			if _, exists := g.bizCodeIndex[code]; !exists {
				g.bizCodeIndex[code] = n.ID
			}
		}
	}

	edgeIDs := make([]string, 0, len(g.Edges))
	for id := range g.Edges {
		edgeIDs = append(edgeIDs, id)
	}
	sort.Strings(edgeIDs)

	undirectedAdj := make(map[string][]string, len(nodeIDs))
	for _, id := range edgeIDs {
		e := g.Edges[id]
		if e == nil || e.SourceNodeID == e.TargetNodeID {
			continue
		}
		if g.Nodes[e.SourceNodeID] == nil || g.Nodes[e.TargetNodeID] == nil {
			continue
		}
		g.allEdgesByNode[e.SourceNodeID] = append(g.allEdgesByNode[e.SourceNodeID], e)
		g.allEdgesByNode[e.TargetNodeID] = append(g.allEdgesByNode[e.TargetNodeID], e)

		fwd := DirectedEdgeView{Edge: e, FromNodeID: e.SourceNodeID, ToNodeID: e.TargetNodeID, Reverse: false}
		g.logicalOutByNode[e.SourceNodeID] = append(g.logicalOutByNode[e.SourceNodeID], fwd)
		g.logicalInByNode[e.TargetNodeID] = append(g.logicalInByNode[e.TargetNodeID], fwd)

		if e.Bidirectional {
			rev := DirectedEdgeView{Edge: e, FromNodeID: e.TargetNodeID, ToNodeID: e.SourceNodeID, Reverse: true}
			g.logicalOutByNode[e.TargetNodeID] = append(g.logicalOutByNode[e.TargetNodeID], rev)
			g.logicalInByNode[e.SourceNodeID] = append(g.logicalInByNode[e.SourceNodeID], rev)
		}

		undirectedAdj[e.SourceNodeID] = append(undirectedAdj[e.SourceNodeID], e.TargetNodeID)
		undirectedAdj[e.TargetNodeID] = append(undirectedAdj[e.TargetNodeID], e.SourceNodeID)
	}

	// Weakly Connected Components (WCC) for Neo4j-style multi-subgraph clustering.
	visited := make(map[string]bool, len(nodeIDs))
	var comps [][]string
	for _, start := range nodeIDs {
		if visited[start] {
			continue
		}
		var comp []string
		queue := []string{start}
		visited[start] = true
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			comp = append(comp, cur)
			for _, next := range undirectedAdj[cur] {
				if !visited[next] {
					visited[next] = true
					queue = append(queue, next)
				}
			}
		}
		sort.Strings(comp)
		comps = append(comps, comp)
	}
	sort.Slice(comps, func(i, j int) bool {
		if len(comps[i]) != len(comps[j]) {
			return len(comps[i]) > len(comps[j])
		}
		return comps[i][0] < comps[j][0]
	})
	g.components = comps
	g.indexesBuilt = true
}

// GetNode returns a GraphNode by ID.
func (g *GraphTopology) GetNode(id string) (*GraphNode, bool) {
	if g == nil {
		return nil, false
	}
	n, ok := g.Nodes[id]
	return n, ok
}

// GetEdge returns a SyncEdge by ID.
func (g *GraphTopology) GetEdge(id string) (*SyncEdge, bool) {
	if g == nil {
		return nil, false
	}
	e, ok := g.Edges[id]
	return e, ok
}

// AllNodesSorted returns all nodes sorted deterministically by (Priority DESC, ID ASC).
func (g *GraphTopology) AllNodesSorted() []*GraphNode {
	if g == nil {
		return nil
	}
	out := make([]*GraphNode, 0, len(g.Nodes))
	for _, n := range g.Nodes {
		if n == nil {
			continue
		}
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Priority != out[j].Priority {
			return out[i].Priority > out[j].Priority
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// AllEdgesSorted returns all edges sorted deterministically by ID.
func (g *GraphTopology) AllEdgesSorted() []*SyncEdge {
	if g == nil {
		return nil
	}
	out := make([]*SyncEdge, 0, len(g.Edges))
	for _, e := range g.Edges {
		if e == nil {
			continue
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// LogicalOutEdges returns all logical outgoing data-flow edge views from nodeID (including reverse views of bidirectional edges).
func (g *GraphTopology) LogicalOutEdges(nodeID string) []DirectedEdgeView {
	if g == nil {
		return nil
	}
	g.ensureIndexes()
	g.indexMu.RLock()
	src := g.logicalOutByNode[nodeID]
	if len(src) == 0 {
		g.indexMu.RUnlock()
		return nil
	}
	out := make([]DirectedEdgeView, len(src))
	copy(out, src)
	g.indexMu.RUnlock()
	return out
}

// LogicalInEdges returns all logical incoming data-flow edge views into nodeID.
func (g *GraphTopology) LogicalInEdges(nodeID string) []DirectedEdgeView {
	if g == nil {
		return nil
	}
	g.ensureIndexes()
	g.indexMu.RLock()
	src := g.logicalInByNode[nodeID]
	if len(src) == 0 {
		g.indexMu.RUnlock()
		return nil
	}
	out := make([]DirectedEdgeView, len(src))
	copy(out, src)
	g.indexMu.RUnlock()
	return out
}

// IncidentEdges returns all edges touching nodeID as either Source or Target.
func (g *GraphTopology) IncidentEdges(nodeID string) []*SyncEdge {
	if g == nil {
		return nil
	}
	g.ensureIndexes()
	g.indexMu.RLock()
	src := g.allEdgesByNode[nodeID]
	if len(src) == 0 {
		g.indexMu.RUnlock()
		return nil
	}
	out := make([]*SyncEdge, len(src))
	copy(out, src)
	g.indexMu.RUnlock()
	return out
}

// Components returns the weakly connected components (subgraphs) of the topology.
func (g *GraphTopology) Components() [][]string {
	if g == nil {
		return nil
	}
	g.ensureIndexes()
	g.indexMu.RLock()
	out := make([][]string, len(g.components))
	for i, c := range g.components {
		cp := make([]string, len(c))
		copy(cp, c)
		out[i] = cp
	}
	g.indexMu.RUnlock()
	return out
}

// DialerNodeID determines which endpoint initiates TCP/WS connections for edge.
func (g *GraphTopology) DialerNodeID(edge *SyncEdge) string {
	if edge == nil {
		return ""
	}
	switch edge.DialDirection {
	case DialTargetToSource:
		return edge.TargetNodeID
	case DialMutual:
		// Deterministic primary dialer for mutual edges to avoid redundant dual-sided lock contention;
		// both sides are permitted to accept/dial if needed.
		return edge.SourceNodeID
	default: // DialSourceToTarget
		return edge.SourceNodeID
	}
}

// ShouldNodeDialEdge reports whether localNodeID should actively schedule sync connections for edge.
func (g *GraphTopology) ShouldNodeDialEdge(localNodeID string, edge *SyncEdge) bool {
	if edge == nil || !edge.Enabled {
		return false
	}
	switch edge.DialDirection {
	case DialSourceToTarget:
		return edge.SourceNodeID == localNodeID
	case DialTargetToSource:
		return edge.TargetNodeID == localNodeID
	case DialMutual:
		return edge.SourceNodeID == localNodeID
	default:
		return edge.SourceNodeID == localNodeID
	}
}

// EdgePeerFor returns the opposite node ID of edge relative to localNodeID.
func EdgePeerFor(edge *SyncEdge, localNodeID string) (string, bool) {
	if edge == nil {
		return "", false
	}
	if edge.SourceNodeID == localNodeID {
		return edge.TargetNodeID, true
	}
	if edge.TargetNodeID == localNodeID {
		return edge.SourceNodeID, true
	}
	return "", false
}

// EdgeBetween verifies that edgeID exists and connects nodeA and nodeB (in either endpoint order).
func (g *GraphTopology) EdgeBetween(edgeID, nodeA, nodeB string) (*SyncEdge, bool) {
	e, ok := g.GetEdge(edgeID)
	if !ok || e == nil {
		return nil, false
	}
	if (e.SourceNodeID == nodeA && e.TargetNodeID == nodeB) ||
		(e.SourceNodeID == nodeB && e.TargetNodeID == nodeA) {
		return e, true
	}
	return nil, false
}

// AreConnected reports whether nodeA and nodeB share at least one edge.
func (g *GraphTopology) AreConnected(nodeA, nodeB string) bool {
	if g == nil || nodeA == "" || nodeB == "" {
		return false
	}
	if nodeA == nodeB {
		n, ok := g.Nodes[nodeA]
		return ok && n != nil
	}
	for _, e := range g.IncidentEdges(nodeA) {
		if e != nil && (e.SourceNodeID == nodeB || e.TargetNodeID == nodeB) {
			return true
		}
	}
	return false
}

// ResolveNodeByBizCode maps a business code to its GraphNode ID in O(1) time.
func (g *GraphTopology) ResolveNodeByBizCode(code string) (string, bool) {
	if g == nil {
		return "", false
	}
	trimmed := strings.TrimSpace(code)
	if trimmed == "" {
		return "", false
	}
	g.ensureIndexes()
	g.indexMu.RLock()
	id, ok := g.bizCodeIndex[trimmed]
	g.indexMu.RUnlock()
	return id, ok
}

// CheckZonePolicy evaluates whether fromID may initiate a TCP connection to toID based on configured ZonePolicies.
// When no matching ZonePolicy exists (or no ZonePolicies are configured), direct reachability is permitted by default.
func (g *GraphTopology) CheckZonePolicy(fromID, toID string) ReachabilityDecision {
	if fromID == toID {
		return ReachabilityDecision{Allowed: true, Reason: "loopback"}
	}
	if g == nil {
		return ReachabilityDecision{Allowed: false, Reason: "graph topology unavailable"}
	}
	from, okF := g.Nodes[fromID]
	to, okT := g.Nodes[toID]
	if !okF || !okT || from == nil || to == nil {
		return ReachabilityDecision{Allowed: false, Reason: "unknown node"}
	}
	if len(g.ZonePolicies) == 0 {
		return ReachabilityDecision{Allowed: true, Reason: "direct graph connectivity allowed"}
	}
	fromZone := strings.TrimSpace(from.NetworkZone)
	toZone := strings.TrimSpace(to.NetworkZone)
	// Evaluate explicit ZonePolicies BEFORE falling back to same-zone allow,
	// so explicit intra-zone isolation policies (e.g. dmz -> dmz blocked or * -> * deny) are respected.
	for _, p := range g.ZonePolicies {
		pf := strings.TrimSpace(p.FromZone)
		pt := strings.TrimSpace(p.ToZone)
		fromMatch := pf == "*" || (fromZone != "" && pf == fromZone)
		toMatch := pt == "*" || (toZone != "" && pt == toZone)
		if fromMatch && toMatch {
			reason := p.Reason
			if reason == "" {
				if p.Allowed && p.RequireBastion {
					reason = fmt.Sprintf("zone policy %s -> %s requires SSH bastion", fromZone, toZone)
				} else if p.Allowed {
					reason = fmt.Sprintf("zone policy %s -> %s direct allowed", fromZone, toZone)
				} else {
					reason = fmt.Sprintf("zone policy %s -> %s blocked by firewall", fromZone, toZone)
				}
			}
			return ReachabilityDecision{
				Allowed:        p.Allowed,
				RequireBastion: p.RequireBastion,
				Reason:         reason,
			}
		}
	}
	if fromZone != "" && fromZone == toZone {
		return ReachabilityDecision{Allowed: true, Reason: fmt.Sprintf("same network zone (%s)", fromZone)}
	}
	return ReachabilityDecision{Allowed: true, Reason: "default zone policy allowed"}
}
