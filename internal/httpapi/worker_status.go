package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"database/sql"
	"strings"

	"github.com/Trendyzima/federated-content/internal/store"
)

func (s *Server) internalWorkerStatus(w http.ResponseWriter, r *http.Request) {
	if s.cfg.FederationIngressToken == "" || !validInternalBearer(r, s.cfg.FederationIngressToken) {
		writeError(w, http.StatusUnauthorized, "internal_auth_required", "A valid Backend service credential is required")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if s.state == nil {
		writeError(w, http.StatusServiceUnavailable, "federation_store_unavailable", "Federation recovery state is unavailable")
		return
	}
	deliveryDeadLetters, inboxDeadLetters, err := s.state.DeadLetterCounts(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "federation_recovery_unavailable", "Federation recovery state could not be read")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "configured",
		"workers": map[string]bool{
			"delivery_worker": s.cfg.DeliveryWorkerEnabled,
			"inbox_worker":    s.cfg.InboxWorkerEnabled,
			"inbox_accept":    s.cfg.InboxAcceptEnabled,
		},
		"dead_letters": map[string]int64{
			"delivery": deliveryDeadLetters,
			"inbox":    inboxDeadLetters,
		},
	})
}


// internalDeadLetters exposes redacted recovery metadata to the Backend only.
func (s *Server) internalDeadLetters(w http.ResponseWriter, r *http.Request) {
	if s.cfg.FederationIngressToken == "" || !validInternalBearer(r, s.cfg.FederationIngressToken) {
		writeError(w, http.StatusUnauthorized, "internal_auth_required", "A valid Backend service credential is required")
		return
	}
	if s.state == nil {
		writeError(w, http.StatusServiceUnavailable, "federation_store_unavailable", "Federation recovery state is unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	switch r.Method {
	case http.MethodGet:
		kind := strings.TrimSpace(r.URL.Query().Get("kind"))
		limit := 25
		if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 1 || value > 100 {
				writeError(w, http.StatusBadRequest, "invalid_dead_letter_limit", "limit must be between 1 and 100")
				return
			}
			limit = value
		}
		items, err := s.state.ListDeadLetters(r.Context(), kind, limit)
		if err != nil {
			if strings.Contains(err.Error(), "kind must be") {
				writeError(w, http.StatusBadRequest, "invalid_dead_letter_kind", "kind must be delivery or inbox")
				return
			}
			writeError(w, http.StatusServiceUnavailable, "dead_letter_list_unavailable", "Federation dead letters could not be listed")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"kind": kind, "items": items, "count": len(items)})
	case http.MethodPost:
		switch r.URL.Path {
		case "/internal/v1/dead-letters/delivery/retry":
			var input struct {
				DeliveryID int64 `json:"delivery_id"`
			}
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			decoder := json.NewDecoder(r.Body)
			if err := decoder.Decode(&input); err != nil || input.DeliveryID < 1 {
				writeError(w, http.StatusBadRequest, "invalid_delivery_id", "A positive delivery_id is required")
				return
			}
			var trailing any
			if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
				writeError(w, http.StatusBadRequest, "invalid_retry_request", "Request must contain one JSON object")
				return
			}
			activityID, err := s.state.RetryDelivery(r.Context(), input.DeliveryID)
			if errors.Is(err, store.ErrNotFound) || errors.Is(err, sql.ErrNoRows) {
				writeError(w, http.StatusNotFound, "dead_letter_not_found", "No retryable delivery dead letter exists for that ID")
				return
			}
			if err != nil {
				writeError(w, http.StatusServiceUnavailable, "dead_letter_retry_unavailable", "Delivery dead letter could not be requeued")
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"requeued": true, "activity_id": activityID})
		case "/internal/v1/dead-letters/inbox/retry":
			var input struct {
				ActivityID string `json:"activity_id"`
			}
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			decoder := json.NewDecoder(r.Body)
			if err := decoder.Decode(&input); err != nil || !strings.HasPrefix(input.ActivityID, "https://") || len(input.ActivityID) > 2048 || strings.ContainsAny(input.ActivityID, "\r\n") {
				writeError(w, http.StatusBadRequest, "invalid_activity_id", "A valid HTTPS activity_id is required")
				return
			}
			var trailing any
			if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
				writeError(w, http.StatusBadRequest, "invalid_retry_request", "Request must contain one JSON object")
				return
			}
			err := s.state.RetryInbox(r.Context(), input.ActivityID)
			if errors.Is(err, sql.ErrNoRows) {
				writeError(w, http.StatusNotFound, "dead_letter_not_found", "No retryable inbox dead letter exists for that activity")
				return
			}
			if err != nil {
				writeError(w, http.StatusServiceUnavailable, "dead_letter_retry_unavailable", "Inbox dead letter could not be requeued")
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"requeued": true, "activity_id": input.ActivityID})
		default:
			writeError(w, http.StatusNotFound, "recovery_route_not_found", "Federation recovery route was not found")
		}
	default:
		w.Header().Set("Allow", "GET, POST")
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "GET or POST required")
	}
}
