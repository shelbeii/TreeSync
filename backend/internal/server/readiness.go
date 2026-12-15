package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/transport"
)

type NodeReadiness struct {
	Ready   bool                `json:"ready"`
	Online  bool                `json:"online"`
	Leader  bool                `json:"leader"`
	DBOK    bool                `json:"db_ok"`
	NodeID  string              `json:"node_id"`
	DBError string              `json:"db_error,omitempty"`
	Capture model.CaptureStatus `json:"capture"`
}

// Readiness is the shared data-plane and console traffic admission probe.
func (a *NodeAgent) Readiness(ctx context.Context) NodeReadiness {
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	out := NodeReadiness{Online: a.IsOnline(), Leader: a.IsLeader(), NodeID: a.Engine.NodeID()}
	dbErr := a.checkDBAlive(ctx)
	out.DBOK = dbErr == nil
	if dbErr != nil {
		out.DBError = dbErr.Error()
	}
	out.Capture, _ = a.captureReadiness(ctx)
	if out.Online && out.Leader && out.DBOK && out.Capture.Ready {
		_, out.Ready = a.LeaderWriteContext(ctx)
	}
	return out
}

type binlogProbeKey struct {
	source   string
	business *storage.MySQLAdapter
	lease    *storage.MySQLAdapter
}

type binlogProbeResult struct {
	key     binlogProbeKey
	checked time.Time
	err     error
}

func (a *NodeAgent) captureReadiness(ctx context.Context) (model.CaptureStatus, error) {
	status, source := a.Engine.CaptureReadiness()
	if !status.Ready {
		return status, &cdc.CaptureUnavailableError{Status: status}
	}
	if status.State != "streaming" {
		return status, nil
	}
	business, _ := a.Engine.DB().(*storage.MySQLAdapter)
	a.leaseMu.RLock()
	lease, _ := a.effectiveLeaseDBLocked().(*storage.MySQLAdapter)
	a.leaseMu.RUnlock()
	var err error
	if source == "" || business == nil || lease == nil {
		err = errors.New("binlog requires an identified MySQL business and lease source")
	} else {
		err = a.probeBinlogSource(ctx, binlogProbeKey{source: source, business: business, lease: lease})
	}
	// A disconnect may have been published while the database probe was in flight.
	current, currentSource := a.Engine.CaptureReadiness()
	a.leaseMu.RLock()
	currentLease, _ := a.effectiveLeaseDBLocked().(*storage.MySQLAdapter)
	a.leaseMu.RUnlock()
	if !current.Ready {
		return current, &cdc.CaptureUnavailableError{Status: current}
	}
	if current != status || currentSource != source || currentLease != lease {
		status = model.CaptureStatus{State: "starting", Code: cdc.BinlogStartingCode}
		return status, &cdc.CaptureUnavailableError{Status: status}
	}
	if err != nil {
		status = captureSourceErrorStatus(err)
		return status, &cdc.CaptureUnavailableError{Status: status, Cause: err}
	}
	return status, nil
}

func (a *NodeAgent) probeBinlogSource(ctx context.Context, key binlogProbeKey) error {
	for {
		a.binlogProbeMu.Lock()
		if cached := a.binlogProbe; cached.key == key && time.Since(cached.checked) < time.Second {
			a.binlogProbeMu.Unlock()
			return cached.err
		}
		if done := a.binlogProbeInFlight; done != nil {
			a.binlogProbeMu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-done:
				continue
			}
		}
		done := make(chan struct{})
		a.binlogProbeInFlight = done
		a.binlogProbeMu.Unlock()

		probeCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		err := key.business.CheckBinlogSource(probeCtx, key.source)
		if err != nil {
			err = fmt.Errorf("business pool: %w", err)
		} else if key.lease != key.business {
			if err = key.lease.CheckBinlogSource(probeCtx, key.source); err != nil {
				err = fmt.Errorf("lease pool: %w", err)
			}
		}
		cancel()

		a.binlogProbeMu.Lock()
		if ctx.Err() == nil {
			a.binlogProbe = binlogProbeResult{key: key, checked: time.Now(), err: err}
		}
		a.binlogProbeInFlight = nil
		close(done)
		a.binlogProbeMu.Unlock()
		return err
	}
}

func captureSourceErrorStatus(err error) model.CaptureStatus {
	var mismatch *storage.BinlogSourceMismatch
	if errors.As(err, &mismatch) {
		return model.CaptureStatus{State: "blocked", Code: cdc.BinlogSourceChangedCode}
	}
	return model.CaptureStatus{State: "blocked", Code: cdc.BinlogSourceUnverifiedCode}
}

func writeCaptureUnavailable(w http.ResponseWriter, err error) bool {
	var unavailable *cdc.CaptureUnavailableError
	var mismatch *storage.BinlogSourceMismatch
	var status model.CaptureStatus
	switch {
	case errors.As(err, &unavailable):
		status = unavailable.Status
	case errors.As(err, &mismatch):
		status = captureSourceErrorStatus(err)
	default:
		return false
	}
	w.Header().Set("X-TreeSync-Error", transport.CaptureUnavailableCode)
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{"capture": status})
	return true
}
