package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func validateGraphDraftAPIInput(draft *cluster.GraphDraftPayload) error {
	if draft == nil || draft.Graph == nil {
		return nil
	}
	for nid, gn := range draft.Graph.Nodes {
		if gn == nil {
			continue
		}
		if err := validateEndpointURL(gn.Endpoint); err != nil {
			return fmt.Errorf("node %s: %w", nid, err)
		}
	}
	for eid, ge := range draft.Graph.Edges {
		if ge == nil {
			continue
		}
		if err := validateBastionAPIInput(ge.Bastion); err != nil {
			return fmt.Errorf("edge %s: %w", eid, err)
		}
	}
	return nil
}

func (s *Server) registerGraphRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/graph/overview", s.handleGraphOverview)
	mux.HandleFunc("GET /api/v1/graph/state", s.handleGraphState)
	mux.HandleFunc("PUT /api/v1/graph/draft", s.handleSaveGraphDraft)
	mux.HandleFunc("DELETE /api/v1/graph/draft", s.handleDiscardGraphDraft)
	mux.HandleFunc("POST /api/v1/graph/validate", s.handleValidateGraphDraft)
	mux.HandleFunc("POST /api/v1/graph/publish/preview", s.handlePreviewGraphPublish)
	mux.HandleFunc("POST /api/v1/graph/publish", s.handlePublishGraphDraft)
	mux.HandleFunc("PUT /api/v1/graph/layout", s.handleSaveGraphLayout)
	mux.HandleFunc("POST /api/v1/graph/convert-from-tree", s.handleConvertTreeToGraph)
	mux.HandleFunc("GET /api/v1/graph/nodes/{nodeId}/tables", s.handleGraphNodeTables)
	mux.HandleFunc("POST /api/v1/graph/edges/{edgeId}/trigger", s.handleGraphTriggerEdge)
	mux.HandleFunc("POST /api/v1/graph/edges/{edgeId}/probe", s.handleGraphProbeEdge)
	mux.HandleFunc("POST /api/v1/graph/edges/{edgeId}/compare", s.handleGraphCompareEdge)
	mux.HandleFunc("POST /api/v1/graph/edges/{edgeId}/repair", s.handleGraphRepairEdge)
	mux.HandleFunc("POST /api/v1/graph/edges/{edgeId}/bootstrap", s.handleGraphBootstrapEdge)
	mux.HandleFunc("GET /api/v1/graph/templates", s.handleListGraphTemplates)
	mux.HandleFunc("POST /api/v1/graph/templates", s.handleUpsertGraphTemplate)
	mux.HandleFunc("DELETE /api/v1/graph/templates/{id}", s.handleDeleteGraphTemplate)
}

func (s *Server) handleGraphOverview(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.mgr.GraphOverview(r.Context()))
}

func (s *Server) handleGraphState(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.mgr.GetGraphState(r.Context()))
}

func (s *Server) handleSaveGraphDraft(w http.ResponseWriter, r *http.Request) {
	var draft cluster.GraphDraftPayload
	if err := json.NewDecoder(r.Body).Decode(&draft); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	if err := validateGraphDraftAPIInput(&draft); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var expectedVer int64
	if r.URL.Query().Has("expected_version") {
		exp, err := strconv.ParseInt(r.URL.Query().Get("expected_version"), 10, 64)
		if err != nil || exp <= 0 {
			writeErr(w, http.StatusBadRequest, errors.New("expected_version must be a positive integer"))
			return
		}
		expectedVer = exp
	}
	state, err := s.mgr.SaveGraphDraftWithExpectedVersion(r.Context(), &draft, expectedVer)
	if err != nil {
		var mismatch *cluster.RuleVersionMismatchError
		if errors.As(err, &mismatch) {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error":           mismatch.Error(),
				"current_version": mismatch.Current,
			})
			return
		}
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) handleDiscardGraphDraft(w http.ResponseWriter, r *http.Request) {
	if err := s.mgr.DiscardGraphDraft(r.Context()); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, s.mgr.GetGraphState(r.Context()))
}

func (s *Server) handleValidateGraphDraft(w http.ResponseWriter, r *http.Request) {
	var draft cluster.GraphDraftPayload
	if err := json.NewDecoder(r.Body).Decode(&draft); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	if err := validateGraphDraftAPIInput(&draft); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	rep := s.mgr.ValidateGraphDraft(r.Context(), &draft)
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handlePreviewGraphPublish(w http.ResponseWriter, r *http.Request) {
	var draft *cluster.GraphDraftPayload
	var body cluster.GraphDraftPayload
	hasBody, err := decodeOptionalJSON(r, &body)
	if err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	if hasBody && body.Graph != nil {
		if err := validateGraphDraftAPIInput(&body); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		draft = &body
	}
	preview, err := s.mgr.PreviewGraphPublish(r.Context(), draft)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, preview)
}

func (s *Server) handlePublishGraphDraft(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ExpectedVersion int64                      `json:"expected_version"`
		Draft           *cluster.GraphDraftPayload `json:"draft,omitempty"`
	}
	if _, err := decodeOptionalJSON(r, &req); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	var inlineDraft *cluster.GraphDraftPayload
	if req.Draft != nil && req.Draft.Graph != nil {
		if err := validateGraphDraftAPIInput(req.Draft); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		inlineDraft = req.Draft
	}
	pub, err := s.mgr.PublishGraphDraftWithInline(r.Context(), req.ExpectedVersion, inlineDraft)
	if err != nil {
		var verErr *cluster.RuleVersionMismatchError
		if errors.As(err, &verErr) {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error":           err.Error(),
				"current_version": verErr.Current,
			})
			return
		}
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	s.invalidateTablesCache()
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "published",
		"publish": pub,
		"state":   s.mgr.GetGraphState(r.Context()),
	})
}

func (s *Server) handleSaveGraphLayout(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Positions map[string]topology.NodePosition   `json:"positions"`
		Groups    map[string]*topology.SubgraphGroup `json:"groups,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	if err := s.mgr.SaveGraphLayout(r.Context(), req.Positions, req.Groups); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "layout_saved"})
}

func (s *Server) handleConvertTreeToGraph(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Publish bool `json:"publish"`
	}
	if _, err := decodeOptionalJSON(r, &req); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	state, pub, err := s.mgr.ConvertTreeToGraph(r.Context(), req.Publish)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.Publish {
		s.invalidateTablesCache()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"state":   state,
		"publish": pub,
	})
}

func (s *Server) handleGraphNodeTables(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	tables, err := s.mgr.ListNodeTableCatalog(r.Context(), nodeID)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"node_id": nodeID,
		"tables":  tables,
	})
}

func classifyGraphEdgeOpError(err error, defaultStatus int) int {
	if err == nil {
		return http.StatusOK
	}
	if errors.Is(err, storage.ErrRepairQuota) {
		return http.StatusInsufficientStorage
	}
	var peerErr *transport.PeerHTTPError
	if errors.Is(err, server.ErrSidecarCapacity) || storage.IsCapacityError(err) || errors.Is(err, storage.ErrLeaseFenced) ||
		(errors.As(err, &peerErr) && peerErr.ErrorCode == transport.SidecarCapacityCode) {
		return http.StatusServiceUnavailable
	}
	if errors.As(err, &peerErr) {
		return http.StatusBadGateway
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "not found") {
		return http.StatusNotFound
	}
	if strings.Contains(msg, "graph mode is not active") || strings.Contains(msg, "is disabled") || strings.Contains(msg, "required") {
		return http.StatusBadRequest
	}
	if strings.Contains(msg, "limit reached") || strings.Contains(msg, "too many") {
		return http.StatusTooManyRequests
	}
	return defaultStatus
}

func (s *Server) handleGraphTriggerEdge(w http.ResponseWriter, r *http.Request) {
	edgeID := r.PathValue("edgeId")
	opCtx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	if err := s.mgr.TriggerEdgeSync(opCtx, edgeID); err != nil {
		writeErr(w, classifyGraphEdgeOpError(err, http.StatusBadGateway), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "synced", "edge_id": edgeID})
}

func (s *Server) handleGraphProbeEdge(w http.ResponseWriter, r *http.Request) {
	edgeID := r.PathValue("edgeId")
	opCtx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	res, err := s.mgr.ProbeEdge(opCtx, edgeID)
	if err != nil {
		writeErr(w, classifyGraphEdgeOpError(err, http.StatusBadRequest), err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGraphCompareEdge(w http.ResponseWriter, r *http.Request) {
	edgeID := r.PathValue("edgeId")
	var req struct {
		TableName string `json:"table_name"`
	}
	if _, err := decodeOptionalJSON(r, &req); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	opCtx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()
	reports, err := s.mgr.CompareEdge(opCtx, edgeID, req.TableName)
	if err != nil {
		writeErr(w, classifyGraphEdgeOpError(err, http.StatusBadRequest), err)
		return
	}
	allConsistent := true
	for _, rep := range reports {
		if !rep.Consistent {
			allConsistent = false
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"edge_id":    edgeID,
		"consistent": allConsistent,
		"reports":    reports,
	})
}

func (s *Server) handleGraphRepairEdge(w http.ResponseWriter, r *http.Request) {
	edgeID := r.PathValue("edgeId")
	var req struct {
		TableName  string                    `json:"table_name"`
		RepairMode model.ReconcileRepairMode `json:"repair_mode"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	if strings.TrimSpace(req.TableName) == "" {
		writeErr(w, http.StatusBadRequest, errors.New("table_name is required"))
		return
	}
	var validatedMode model.ReconcileRepairMode
	if req.RepairMode != "" {
		var err error
		validatedMode, err = server.ValidateRepairMode(req.RepairMode)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	opCtx, cancel := context.WithTimeout(r.Context(), 15*time.Minute)
	defer cancel()
	rep, bd, err := s.mgr.RepairEdge(opCtx, edgeID, req.TableName, validatedMode)
	if err != nil {
		writeErr(w, classifyGraphEdgeOpError(err, http.StatusBadRequest), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"edge_id":   edgeID,
		"report":    rep,
		"breakdown": bd,
	})
}

func (s *Server) handleGraphBootstrapEdge(w http.ResponseWriter, r *http.Request) {
	edgeID := r.PathValue("edgeId")
	opCtx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	res, err := s.mgr.BootstrapEdge(opCtx, edgeID)
	if err != nil {
		writeErr(w, classifyGraphEdgeOpError(err, http.StatusBadRequest), err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleListGraphTemplates(w http.ResponseWriter, r *http.Request) {
	st := s.mgr.GetGraphState(r.Context())
	tpls := st.Live.RuleTemplates
	if st.Draft != nil {
		tpls = st.Draft.RuleTemplates
	}
	if tpls == nil {
		tpls = []*rules.RuleTemplate{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"templates": tpls,
	})
}

func (s *Server) handleUpsertGraphTemplate(w http.ResponseWriter, r *http.Request) {
	var tpl rules.RuleTemplate
	if err := json.NewDecoder(r.Body).Decode(&tpl); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	updated, err := s.mgr.UpsertGraphTemplate(r.Context(), &tpl)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteGraphTemplate(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	updated, err := s.mgr.DeleteGraphTemplate(r.Context(), id)
	if err != nil {
		var inUse *cluster.ErrTemplateInUse
		if errors.As(err, &inUse) {
			writeErr(w, http.StatusConflict, err)
			return
		}
		var notFound *cluster.ErrTemplateNotFound
		if errors.As(err, &notFound) {
			writeErr(w, http.StatusNotFound, err)
			return
		}
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}
