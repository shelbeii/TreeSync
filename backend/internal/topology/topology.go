package topology

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// TransportMode defines how a child node exchanges sync data with its parent node.
type TransportMode string

const (
	// TransportParentPullPush means the parent initiates HTTP(S) connections to the child
	// to pull upstream events and push downstream events. Requires NO inbound port on parent
	// and NO bastion host even under asymmetric firewalls.
	TransportParentPullPush TransportMode = "parent_pull_push"

	// TransportReverseWSTunnel means the parent dials a persistent WebSocket to the child,
	// establishing a low-latency duplex stream where both sides push events in real time.
	TransportReverseWSTunnel TransportMode = "reverse_ws_tunnel"

	// TransportDirectPushPull means parent and child can mutually connect directly.
	TransportDirectPushPull TransportMode = "direct_push_pull"

	// TransportSSHBastion means the child dials the parent via an SSH jump host tunnel.
	TransportSSHBastion TransportMode = "ssh_bastion"
)

// CaptureMode defines which CDC plugin captures local DB mutations.
type CaptureMode string

const (
	CaptureTriggerOutbox CaptureMode = "trigger_outbox"
	CaptureMySQLBinlog   CaptureMode = "mysql_binlog"
	CaptureWatermarkPoll CaptureMode = "watermark_poll"
)

// DBConfig defines the database connection for a TreeSync node.
// DSN is intentionally excluded from JSON serialization so database credentials
// are never exposed over Control Plane APIs, propagated to peers, or stored in _sync_config.
type DBConfig struct {
	Driver      string      `json:"driver" yaml:"driver"`                       // "mysql" or "sqlite"
	DSN         string      `json:"-" yaml:"dsn"`
	Schema      string      `json:"schema,omitempty" yaml:"schema,omitempty"`
	MetaDB      string      `json:"meta_db,omitempty" yaml:"meta_db,omitempty"` // Optional dedicated metadata DB on same MySQL instance (e.g. "treesync_meta")
	CaptureMode CaptureMode `json:"capture_mode" yaml:"capture_mode"`
}

// BastionConfig holds optional SSH jump-host credentials for TransportSSHBastion.
// Password and PrivateKeyPEM are strictly excluded from outbound JSON serialization so SSH secrets
// are NEVER leaked over Control Plane APIs, propagated to unrelated peers, or persisted to _sync_config.
type BastionConfig struct {
	Enabled            bool   `json:"enabled" yaml:"enabled"`
	Host               string `json:"host" yaml:"host"`
	Port               int    `json:"port" yaml:"port"`
	Username           string `json:"username" yaml:"username"`
	Password           string `json:"password,omitempty" yaml:"password,omitempty"`
	PrivateKeyPath     string `json:"private_key_path,omitempty" yaml:"private_key_path,omitempty"`
	PrivateKeyPEM      string `json:"private_key_pem,omitempty" yaml:"private_key_pem,omitempty"`
	KnownHostsPath     string `json:"known_hosts_path,omitempty" yaml:"known_hosts_path,omitempty"`
	HostKeyFingerprint string `json:"host_key_fingerprint,omitempty" yaml:"host_key_fingerprint,omitempty"`
	HasPassword        bool   `json:"has_password,omitempty" yaml:"-"`
	HasPrivateKey      bool   `json:"has_private_key,omitempty" yaml:"-"`
	HasKnownHosts      bool   `json:"has_known_hosts,omitempty" yaml:"-"`
}

// MarshalJSON populates read-only credential presence flags while keeping secret values
// and local server filesystem paths (private_key_path / known_hosts_path) redacted from wire JSON.
func (b BastionConfig) MarshalJSON() ([]byte, error) {
	type wireBastion struct {
		Enabled            bool   `json:"enabled"`
		Host               string `json:"host"`
		Port               int    `json:"port"`
		Username           string `json:"username"`
		HostKeyFingerprint string `json:"host_key_fingerprint,omitempty"`
		HasPassword        bool   `json:"has_password,omitempty"`
		HasPrivateKey      bool   `json:"has_private_key,omitempty"`
		HasKnownHosts      bool   `json:"has_known_hosts,omitempty"`
	}
	return json.Marshal(wireBastion{
		Enabled:            b.Enabled,
		Host:               b.Host,
		Port:               b.Port,
		Username:           b.Username,
		HostKeyFingerprint: b.HostKeyFingerprint,
		HasPassword:        b.HasPassword || b.Password != "",
		HasPrivateKey:      b.HasPrivateKey || b.PrivateKeyPEM != "" || b.PrivateKeyPath != "",
		HasKnownHosts:      b.HasKnownHosts || b.KnownHostsPath != "",
	})
}

func normalizeBastionPort(port int) int {
	if port <= 0 {
		return 22
	}
	return port
}

// PreserveBastionSecretsIfSameTarget copies redacted SSH Bastion credentials and host-key paths
// from prev into dst ONLY when both configs are enabled and target the exact same jump-host
// identity (normalized Host, Port, Username, and any explicitly specified HostKeyFingerprint).
// This prevents confused-deputy credential exfiltration when a caller swaps host/port/username.
func PreserveBastionSecretsIfSameTarget(dst, prev *BastionConfig) {
	if dst == nil || prev == nil || !dst.Enabled || !prev.Enabled {
		return
	}
	dstHost := strings.ToLower(strings.TrimSpace(dst.Host))
	prevHost := strings.ToLower(strings.TrimSpace(prev.Host))
	dstUser := strings.TrimSpace(dst.Username)
	prevUser := strings.TrimSpace(prev.Username)
	if dstHost == "" || dstHost != prevHost ||
		normalizeBastionPort(dst.Port) != normalizeBastionPort(prev.Port) ||
		dstUser != prevUser {
		return
	}
	dstFP := strings.TrimSpace(dst.HostKeyFingerprint)
	prevFP := strings.TrimSpace(prev.HostKeyFingerprint)
	// Reject secret inheritance whenever the caller introduces OR changes HostKeyFingerprint
	// (including prevFP == "", where HostKeyFingerprint would override a pinned KnownHostsPath!).
	if dstFP != "" && dstFP != prevFP {
		return
	}
	dstKH := strings.TrimSpace(dst.KnownHostsPath)
	prevKH := strings.TrimSpace(prev.KnownHostsPath)
	if dstKH != "" && prevKH != "" && dstKH != prevKH {
		return
	}
	if dst.Password == "" && prev.Password != "" {
		dst.Password = prev.Password
	}
	if dst.PrivateKeyPEM == "" && prev.PrivateKeyPEM != "" {
		dst.PrivateKeyPEM = prev.PrivateKeyPEM
	}
	if dst.PrivateKeyPath == "" && prev.PrivateKeyPath != "" {
		dst.PrivateKeyPath = prev.PrivateKeyPath
	}
	if dst.KnownHostsPath == "" && prev.KnownHostsPath != "" {
		dst.KnownHostsPath = prev.KnownHostsPath
	}
	if dst.HostKeyFingerprint == "" && prev.HostKeyFingerprint != "" {
		dst.HostKeyFingerprint = prev.HostKeyFingerprint
	}
}

// Node represents any node in the N-level hierarchical tree (Group, Branch, Station, Sub-Station, etc.).
type Node struct {
	ID                  string        `json:"id" yaml:"id"`
	Name                string        `json:"name" yaml:"name"`
	Role                string        `json:"role" yaml:"role"` // e.g., "group", "branch", "station", "sub_station"
	ParentID            string        `json:"parent_id" yaml:"parent_id"`
	Level               int           `json:"level" yaml:"level"`
	Path                string        `json:"path" yaml:"path"`
	Endpoint            string        `json:"endpoint" yaml:"endpoint"` // e.g., "http://127.0.0.1:18081"
	TransportMode       TransportMode `json:"transport_mode" yaml:"transport_mode"`
	Bastion             BastionConfig `json:"bastion" yaml:"bastion"`
	AllowDirectFailover bool          `json:"allow_direct_failover" yaml:"allow_direct_failover"`
	DB                  DBConfig      `json:"db" yaml:"db"`
	Online              bool          `json:"online" yaml:"online"`
	Tags                []string      `json:"tags,omitempty" yaml:"tags,omitempty"`
	BizCodes            []string      `json:"biz_codes,omitempty" yaml:"biz_codes,omitempty"` // Business org/dept/section codes owned by this node (e.g. ["3313", "325"])
}

// ValidateNodeID rejects characters that would corrupt materialized paths ("/") or HMAC canonicalization ("|"),
// including leading or trailing whitespace.
func ValidateNodeID(id string) error {
	if strings.TrimSpace(id) == "" {
		return errors.New("topology node id cannot be empty")
	}
	if strings.ContainsAny(id, "/|\\ \t\r\n") {
		return fmt.Errorf("topology node id %q contains forbidden characters ('/', '|', '\\', or whitespace)", id)
	}
	return nil
}

// Topology manages an arbitrary-depth tree of nodes and validates reachability constraints.
type Topology struct {
	Version      int64              `json:"version" yaml:"version"`
	Nodes        map[string]*Node   `json:"nodes" yaml:"nodes"`
	rootID       string             // precomputed by Recompute() for O(1) Root()
	childrenByID map[string][]*Node // precomputed adjacency index by Recompute() for O(1) ChildrenOf()
	bizCodeIndex map[string]string  // precomputed biz_code -> nodeID index by Recompute() for O(1) lookup
}

// NormalizeBizCodes trims whitespace, drops empty entries, and deduplicates preserving order.
func NormalizeBizCodes(codes []string) []string {
	if len(codes) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(codes))
	out := make([]string, 0, len(codes))
	for _, raw := range codes {
		c := strings.TrimSpace(raw)
		if c == "" {
			continue
		}
		if _, ok := seen[c]; ok {
			continue
		}
		seen[c] = struct{}{}
		out = append(out, c)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// NewTopology builds a validated Topology from a slice of nodes.
func NewTopology(version int64, nodes []*Node) (*Topology, error) {
	t := &Topology{
		Version: version,
		Nodes:   make(map[string]*Node, len(nodes)),
	}
	for _, n := range nodes {
		if n == nil {
			return nil, errors.New("topology node cannot be nil")
		}
		if err := ValidateNodeID(n.ID); err != nil {
			return nil, err
		}
		if _, exists := t.Nodes[n.ID]; exists {
			return nil, fmt.Errorf("duplicate topology node id: %s", n.ID)
		}
		cp := *n
		if len(n.Tags) > 0 {
			cp.Tags = append([]string(nil), n.Tags...)
		} else {
			cp.Tags = nil
		}
		cp.BizCodes = NormalizeBizCodes(n.BizCodes)
		if cp.TransportMode == "" && cp.ParentID != "" {
			cp.TransportMode = TransportParentPullPush
		}
		if cp.DB.CaptureMode == "" {
			cp.DB.CaptureMode = CaptureTriggerOutbox
		}
		t.Nodes[cp.ID] = &cp
	}
	if err := t.Recompute(); err != nil {
		return nil, err
	}
	return t, nil
}

// Clone returns a deep copy of the Topology.
func (t *Topology) Clone() *Topology {
	if t == nil {
		return nil
	}
	cp := &Topology{
		Version: t.Version,
		Nodes:   make(map[string]*Node, len(t.Nodes)),
	}
	for id, n := range t.Nodes {
		if n == nil {
			continue
		}
		nc := *n
		if len(n.Tags) > 0 {
			nc.Tags = append([]string(nil), n.Tags...)
		} else {
			nc.Tags = nil
		}
		if len(n.BizCodes) > 0 {
			nc.BizCodes = NormalizeBizCodes(n.BizCodes)
		} else {
			nc.BizCodes = nil
		}
		cp.Nodes[id] = &nc
	}
	cp.rebuildIndexes()
	return cp
}

func (t *Topology) rebuildIndexes() {
	t.rootID = ""
	t.childrenByID = make(map[string][]*Node, len(t.Nodes))
	t.bizCodeIndex = make(map[string]string)
	ids := make([]string, 0, len(t.Nodes))
	for id := range t.Nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		n := t.Nodes[id]
		if n == nil {
			continue
		}
		if n.ParentID == "" {
			t.rootID = n.ID
		} else {
			t.childrenByID[n.ParentID] = append(t.childrenByID[n.ParentID], n)
		}
		n.BizCodes = NormalizeBizCodes(n.BizCodes)
		for _, code := range n.BizCodes {
			if _, exists := t.bizCodeIndex[code]; !exists {
				t.bizCodeIndex[code] = n.ID
			}
		}
	}
	for pid := range t.childrenByID {
		kids := t.childrenByID[pid]
		sort.Slice(kids, func(i, j int) bool { return kids[i].ID < kids[j].ID })
	}
}

// ResolveNodeByBizCode maps a business org/dept/section code (configured on Node.BizCodes)
// to its topology Node ID in O(1) time.
func (t *Topology) ResolveNodeByBizCode(code string) (string, bool) {
	if t == nil {
		return "", false
	}
	trimmed := strings.TrimSpace(code)
	if trimmed == "" {
		return "", false
	}
	if t.bizCodeIndex != nil {
		id, ok := t.bizCodeIndex[trimmed]
		return id, ok
	}
	// Fallback when Topology was deserialized directly without Recompute()
	ids := make([]string, 0, len(t.Nodes))
	for id := range t.Nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		n := t.Nodes[id]
		if n == nil {
			continue
		}
		for _, c := range n.BizCodes {
			if strings.TrimSpace(c) == trimmed {
				return id, true
			}
		}
	}
	return "", false
}

// Recompute validates tree acyclicity, single root, parent references, and computes Level, Path, and adjacency indexes.
func (t *Topology) Recompute() error {
	if t == nil {
		return nil
	}
	if len(t.Nodes) == 0 {
		t.rootID = ""
		t.childrenByID = nil
		t.bizCodeIndex = nil
		return nil
	}
	roots := 0
	for id, n := range t.Nodes {
		if n == nil {
			return fmt.Errorf("topology node %q cannot be nil", id)
		}
		if err := ValidateNodeID(n.ID); err != nil {
			return err
		}
		if n.ID != id {
			return fmt.Errorf("topology node map key %q mismatches node.id %q", id, n.ID)
		}
		if n.ParentID == "" {
			roots++
		} else {
			if parent, ok := t.Nodes[n.ParentID]; !ok || parent == nil {
				return fmt.Errorf("node %q references missing parent %q", n.ID, n.ParentID)
			}
			if n.ParentID == n.ID {
				return fmt.Errorf("node %q cannot be its own parent", n.ID)
			}
		}
	}
	if roots != 1 {
		return fmt.Errorf("topology must have exactly 1 root node, found %d", roots)
	}

	// Compute materialized paths with cycle guard.
	for _, n := range t.Nodes {
		visited := map[string]bool{}
		chain := []string{}
		cur := n
		for cur != nil {
			if visited[cur.ID] {
				return fmt.Errorf("cycle detected in topology involving node %q", cur.ID)
			}
			visited[cur.ID] = true
			chain = append(chain, cur.ID)
			if cur.ParentID == "" {
				break
			}
			cur = t.Nodes[cur.ParentID]
		}
		// Reverse chain to root -> ... -> n
		for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
			chain[i], chain[j] = chain[j], chain[i]
		}
		n.Level = len(chain) - 1
		n.Path = "/" + strings.Join(chain, "/") + "/"
	}
	t.rebuildIndexes()
	return nil
}

// Root returns the level-0 root node (e.g., Group HQ).
func (t *Topology) Root() *Node {
	if t == nil {
		return nil
	}
	if t.rootID != "" {
		if n, ok := t.Nodes[t.rootID]; ok && n != nil && n.ParentID == "" {
			return n
		}
	}
	for _, n := range t.Nodes {
		if n != nil && n.ParentID == "" {
			return n
		}
	}
	return nil
}

// Get returns a node by ID.
func (t *Topology) Get(id string) (*Node, bool) {
	if t == nil {
		return nil, false
	}
	n, ok := t.Nodes[id]
	return n, ok
}

// AllSorted returns all nodes sorted deterministically by (Level, Path, ID).
func (t *Topology) AllSorted() []*Node {
	if t == nil {
		return nil
	}
	out := make([]*Node, 0, len(t.Nodes))
	for _, n := range t.Nodes {
		if n != nil {
			out = append(out, n)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Level != out[j].Level {
			return out[i].Level < out[j].Level
		}
		if out[i].Path != out[j].Path {
			return out[i].Path < out[j].Path
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// ParentOf returns the immediate parent of nodeID, or nil for root.
func (t *Topology) ParentOf(nodeID string) *Node {
	if t == nil {
		return nil
	}
	n, ok := t.Nodes[nodeID]
	if !ok || n == nil || n.ParentID == "" {
		return nil
	}
	return t.Nodes[n.ParentID]
}

// ChildrenOf returns the immediate children of nodeID sorted by ID.
func (t *Topology) ChildrenOf(nodeID string) []*Node {
	if t == nil {
		return nil
	}
	if t.childrenByID != nil {
		kids := t.childrenByID[nodeID]
		if len(kids) == 0 {
			return nil
		}
		out := make([]*Node, len(kids))
		copy(out, kids)
		return out
	}
	var children []*Node
	for _, n := range t.Nodes {
		if n != nil && n.ParentID == nodeID {
			children = append(children, n)
		}
	}
	sort.Slice(children, func(i, j int) bool { return children[i].ID < children[j].ID })
	return children
}

// NeighborsOf returns parent (if any) + immediate children of nodeID.
func (t *Topology) NeighborsOf(nodeID string) []*Node {
	if t == nil {
		return nil
	}
	var out []*Node
	if p := t.ParentOf(nodeID); p != nil {
		out = append(out, p)
	}
	out = append(out, t.ChildrenOf(nodeID)...)
	return out
}

// IsAncestor reports whether ancestorID is a strict ancestor of descendantID.
func (t *Topology) IsAncestor(ancestorID, descendantID string) bool {
	if t == nil || ancestorID == descendantID {
		return false
	}
	a, okA := t.Nodes[ancestorID]
	d, okD := t.Nodes[descendantID]
	if !okA || !okD || a == nil || d == nil || a.Path == "" || d.Path == "" {
		return false
	}
	return strings.HasPrefix(d.Path, a.Path)
}

// IsInSubtree reports whether targetID equals rootID or is a descendant of rootID.
func (t *Topology) IsInSubtree(rootID, targetID string) bool {
	if t == nil || rootID == "" || targetID == "" {
		return false
	}
	if rootID == targetID {
		n, ok := t.Nodes[rootID]
		return ok && n != nil
	}
	return t.IsAncestor(rootID, targetID)
}

// AncestorsOf returns all strict ancestors of nodeID ordered from nearest parent up to root.
func (t *Topology) AncestorsOf(nodeID string) []*Node {
	if t == nil {
		return nil
	}
	var out []*Node
	visited := map[string]bool{nodeID: true}
	cur := t.ParentOf(nodeID)
	for cur != nil {
		if visited[cur.ID] {
			break
		}
		visited[cur.ID] = true
		out = append(out, cur)
		cur = t.ParentOf(cur.ID)
	}
	return out
}

// DescendantsOf returns all strict descendants of nodeID sorted by level and ID.
func (t *Topology) DescendantsOf(nodeID string) []*Node {
	if t == nil {
		return nil
	}
	root, ok := t.Nodes[nodeID]
	if !ok || root == nil || root.Path == "" {
		return nil
	}
	var out []*Node
	for _, n := range t.Nodes {
		if n != nil && n.ID != nodeID && n.Path != "" && strings.HasPrefix(n.Path, root.Path) {
			out = append(out, n)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Level != out[j].Level {
			return out[i].Level < out[j].Level
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// SubtreeSet returns a set of node IDs containing rootID and all its descendants.
func (t *Topology) SubtreeSet(rootID string) map[string]bool {
	set := make(map[string]bool)
	if t == nil {
		return set
	}
	if n, ok := t.Nodes[rootID]; !ok || n == nil {
		return set
	}
	set[rootID] = true
	for _, d := range t.DescendantsOf(rootID) {
		set[d.ID] = true
	}
	return set
}

// ReachabilityDecision describes whether node A is permitted by network policy to initiate a TCP connection to node B.
type ReachabilityDecision struct {
	Allowed        bool   `json:"allowed"`
	RequireBastion bool   `json:"require_bastion"`
	Reason         string `json:"reason"`
}

// CheckAsymmetricNetworkPolicy enforces the real-world enterprise firewall policy:
//   - Top-down: any ancestor (e.g. Group -> Branch, Group -> Station, Branch -> Station) can dial directly.
//   - Level 1 -> Level 0 (Branch -> Group): allowed ONLY via SSH Bastion jump host.
//   - Level >= 2 -> Level 0 (Station/Sub-station -> Group): strictly BLOCKED by firewall.
//   - Adjacent lower -> upper for Level >= 2 (Station -> Branch, Sub-Station -> Station): direct access allowed.
//   - Cross-branch lateral dialing: blocked by default (traffic must route through common ancestor).
func (t *Topology) CheckAsymmetricNetworkPolicy(fromID, toID string) ReachabilityDecision {
	if fromID == toID {
		return ReachabilityDecision{Allowed: true, Reason: "loopback"}
	}
	if t == nil {
		return ReachabilityDecision{Allowed: false, Reason: "topology unavailable"}
	}
	from, okF := t.Nodes[fromID]
	to, okT := t.Nodes[toID]
	if !okF || !okT || from == nil || to == nil {
		return ReachabilityDecision{Allowed: false, Reason: "unknown node"}
	}

	// Top-down: Ancestor -> Descendant is always directly reachable (Group -> Branch, Group -> Station, Branch -> Station)
	if t.IsAncestor(fromID, toID) {
		return ReachabilityDecision{Allowed: true, RequireBastion: false, Reason: "top-down direct reachability"}
	}

	// Bottom-up: Descendant -> Ancestor
	if t.IsAncestor(toID, fromID) {
		// To Root (Level 0 / Group):
		if to.Level == 0 {
			if from.Level == 1 {
				return ReachabilityDecision{
					Allowed:        true,
					RequireBastion: true,
					Reason:         "branch-to-group requires SSH bastion tunnel",
				}
			}
			return ReachabilityDecision{
				Allowed:        false,
				RequireBastion: false,
				Reason:         "station/lower-tier cannot directly access group (firewall blocked)",
			}
		}
		// Adjacent lower-to-upper (e.g. Station -> Branch, Sub-Station -> Station): direct access allowed
		if from.Level-to.Level == 1 {
			return ReachabilityDecision{Allowed: true, RequireBastion: false, Reason: "adjacent tier mutual direct access"}
		}
		return ReachabilityDecision{
			Allowed: false,
			Reason:  "multi-hop upward direct access blocked; must relay via parent",
		}
	}

	return ReachabilityDecision{
		Allowed: false,
		Reason:  "cross-branch direct access blocked; must route via common ancestor",
	}
}

// FailoverBypassTargets returns descendants of an offline direct child that the current node
// (typically Group HQ) can directly reach and temporarily manage until the intermediate node recovers.
func (t *Topology) FailoverBypassTargets(parentID string) []*Node {
	if t == nil {
		return nil
	}
	var bypass []*Node
	visited := map[string]bool{parentID: true}
	for _, child := range t.ChildrenOf(parentID) {
		if child == nil || visited[child.ID] {
			continue
		}
		visited[child.ID] = true
		if child.Online {
			continue
		}
		// Child is offline -> check its immediate children (and further down if also offline)
		queue := t.ChildrenOf(child.ID)
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			if cur == nil || visited[cur.ID] {
				continue
			}
			visited[cur.ID] = true
			if cur.Online && cur.AllowDirectFailover {
				dec := t.CheckAsymmetricNetworkPolicy(parentID, cur.ID)
				if dec.Allowed && !dec.RequireBastion {
					bypass = append(bypass, cur)
				}
			} else if !cur.Online {
				queue = append(queue, t.ChildrenOf(cur.ID)...)
			}
		}
	}
	return bypass
}
