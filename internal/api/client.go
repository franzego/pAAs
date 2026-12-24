package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/franzego/paas/internal/logs"
	"github.com/franzego/paas/internal/services"
	"github.com/go-chi/chi/v5"
)

const (
	maxDeployBodyBytes  = 1 << 20 // 1 MiB
	defaultSSEKeepalive = 15 * time.Second
)

type Handler struct {
	deployer          *services.Deployer
	keepaliveInterval time.Duration
}

func NewHandler(deployer *services.Deployer) *Handler {
	return &Handler{
		deployer:          deployer,
		keepaliveInterval: defaultSSEKeepalive,
	}
}

type Request struct {
	RepoURL string `json:"repo_url"`
}

type Response struct {
	DeploymentID string `json:"deployment_id"`
	ServiceID    string `json:"service_id"`
	Domain       string `json:"domain"`
	Status       string `json:"status"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func (h *Handler) Deploy(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxDeployBodyBytes)

	var req Request
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON request body")
		return
	}

	res, err := h.deployer.StartDeploy(r.Context(), req.RepoURL)
	if err != nil {
		var svcErr *services.ServiceError
		if errors.As(err, &svcErr) {
			if svcErr.IsInternal() {
				slog.Error("failed to start deploy", "repo_url", req.RepoURL, "err", svcErr.Unwrap())
			}
			writeError(w, svcErr.Status, svcErr.Error())
			return
		}
		slog.Error("failed to start deploy", "repo_url", req.RepoURL, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to start deployment")
		return
	}

	writeJSON(w, http.StatusAccepted, Response{
		DeploymentID: res.DeploymentID,
		ServiceID:    res.ServiceID,
		Domain:       res.Domain,
		Status:       res.Status,
	})
}

func (h *Handler) StreamLogs(w http.ResponseWriter, r *http.Request) {
	deploymentID := chi.URLParam(r, "id")
	if deploymentID == "" {
		writeError(w, http.StatusBadRequest, "deployment id is required")
		return
	}

	dep, err := h.deployer.GetDeployment(r.Context(), deploymentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "deployment not found")
			return
		}
		slog.Error("failed to fetch deployment for log stream", "deployment_id", deploymentID, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to load deployment")
		return
	}

	var afterID int64
	if raw := r.Header.Get("Last-Event-ID"); raw != "" {
		if parsed, parseErr := strconv.ParseInt(raw, 10, 64); parseErr == nil && parsed > 0 {
			afterID = parsed
		}
	}

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	hub := h.deployer.LogHub()

	// If the deployment finished before a server restart (or after buffer eviction),
	// emit a single terminal "done" event instead of waiting forever.
	if !hub.HasStream(deploymentID) && isTerminalDeployStatus(dep.Status) {
		w.WriteHeader(http.StatusOK)
		_ = writeSSEEvent(w, logs.Event{
			ID:        1,
			Type:      "done",
			Status:    dep.Status,
			Error:     dep.ErrorMessage,
			Timestamp: time.Now().UTC(),
		})
		_ = rc.Flush()
		return
	}

	history, ch, closed, unsub := hub.Subscribe(deploymentID, afterID)
	defer unsub()

	w.WriteHeader(http.StatusOK)
	for _, ev := range history {
		if err := writeSSEEvent(w, ev); err != nil {
			return
		}
	}
	if err := rc.Flush(); err != nil {
		return
	}
	if closed {
		return
	}

	ticker := time.NewTicker(h.keepaliveInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if err := writeSSEEvent(w, ev); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
			if ev.Type == "done" {
				return
			}
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}

func writeSSEEvent(w http.ResponseWriter, ev logs.Event) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	eventType := ev.Type
	if eventType == "" {
		eventType = "message"
	}
	_, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.ID, eventType, payload)
	return err
}

func isTerminalDeployStatus(status string) bool {
	switch status {
	case "live", "standby", "stopped", "failed", "superseded":
		return true
	default:
		return false
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}
