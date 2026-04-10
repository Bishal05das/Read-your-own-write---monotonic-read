package handler

import (
	"encoding/json"
	"net/http"
	"strings"

	"postgres-go-consistency-lab/internal/db"
)

type Handler struct {
	Store *db.Store
}

type writeMessageRequest struct {
	UserID  string `json:"user_id"`
	Content string `json:"content"`
}

func New(store *db.Store) *Handler {
	return &Handler{Store: store}
}

func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (h *Handler) WriteMessage(w http.ResponseWriter, r *http.Request) {
	var req writeMessageRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json"})
		return
	}

	req.UserID = strings.TrimSpace(req.UserID)
	req.Content = strings.TrimSpace(req.Content)
	msg, lsn, err := h.Store.WriteMessage(r.Context(), req.UserID, req.Content)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"message":      msg,
		"required_lsn": lsn,
		"note":         "future reads for this user should only use replicas that have replayed at least this LSN",
	})
}

func (h *Handler) MyMessages(w http.ResponseWriter, r *http.Request) {
	userID := strings.TrimSpace(r.URL.Query().Get("user_id"))
	if userID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "user_id is required"})
		return
	}

	messages, source, statuses, err := h.Store.ListMyMessages(r.Context(), userID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}

	g, _ := h.Store.GetGuarantee(r.Context(), userID)
	writeJSON(w, http.StatusOK, map[string]any{
		"source":    source,
		"guarantee": g,
		"replicas":  statuses,
		"messages":  messages,
	})
}

func (h *Handler) PublicMessages(w http.ResponseWriter, r *http.Request) {
	messages, source, statuses, err := h.Store.ListPublicMessages(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"source":   source,
		"replicas": statuses,
		"messages": messages,
	})
}

func (h *Handler) ReplicaStatus(w http.ResponseWriter, r *http.Request) {
	userID := strings.TrimSpace(r.URL.Query().Get("user_id"))
	g := db.Guarantee{UserID: userID}
	if userID != "" {
		stored, err := h.Store.GetGuarantee(r.Context(), userID)
		if err == nil {
			g = stored
		}
	}

	statuses, err := h.Store.ReplicaStatuses(r.Context(), g)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"guarantee": g,
		"replicas":  statuses,
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
