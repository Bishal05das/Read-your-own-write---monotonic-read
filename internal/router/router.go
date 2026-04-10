package router

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"postgres-go-consistency-lab/internal/db"
	"postgres-go-consistency-lab/internal/handler"
)

func New(store *db.Store) http.Handler {
	h := handler.New(store)
	r := chi.NewRouter()

	r.Get("/health", h.Health)
	r.Post("/write-message", h.WriteMessage)
	r.Get("/my-messages", h.MyMessages)
	r.Get("/public-messages", h.PublicMessages)
	r.Get("/replica-status", h.ReplicaStatus)

	return r
}
