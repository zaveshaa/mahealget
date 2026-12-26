package server

import (
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"

	"mahealget/internal/domain"
)

type API struct {
	repo   domain.Repository
	cache  domain.Cache
	apiKey string
	logger *slog.Logger
}

func NewHandler(repo domain.Repository, cache domain.Cache, apiKey string, logger *slog.Logger) http.Handler {
	a := &API{repo: repo, cache: cache, apiKey: apiKey, logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", a.health)
	mux.Handle("GET /nodes", a.withAPIKey(http.HandlerFunc(a.nodes)))
	mux.Handle("GET /nodes/{host}/metrics", a.withAPIKey(http.HandlerFunc(a.metrics)))
	mux.Handle("GET /nodes/{host}/history", a.withAPIKey(http.HandlerFunc(a.history)))
	return mux
}

func (a *API) withAPIKey(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		provided := r.Header.Get("X-API-Key")
		if subtle.ConstantTimeCompare([]byte(provided), []byte(a.apiKey)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *API) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *API) nodes(w http.ResponseWriter, r *http.Request) {
	snaps, err := a.cache.ListLatest(r.Context())
	if err != nil {
		a.logger.Error("list latest", "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "cache unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, snaps)
}

func (a *API) metrics(w http.ResponseWriter, r *http.Request) {
	host := r.PathValue("host")
	snap, found, err := a.cache.GetLatest(r.Context(), host)
	if err != nil {
		a.logger.Error("get latest", "host", host, "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "cache unavailable"})
		return
	}
	if !found {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "node not found"})
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (a *API) history(w http.ResponseWriter, r *http.Request) {
	host := r.PathValue("host")
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid limit"})
			return
		}
		if n > 1000 {
			n = 1000
		}
		limit = n
	}

	snaps, err := a.repo.History(r.Context(), host, limit)
	if err != nil {
		a.logger.Error("query history", "host", host, "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "database unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, snaps)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
