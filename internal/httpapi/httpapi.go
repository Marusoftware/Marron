package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Marusoftware/Marron/internal/resources"
	"github.com/jackc/pgx/v5/pgxpool"
)

type ResourceService interface {
	Create(context.Context, resources.CreateInput) (resources.Resource, error)
	List(context.Context, int) ([]resources.Resource, error)
}

func New(pool *pgxpool.Pool, resourceService ResourceService, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pool.Ping(ctx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("GET /api/v1/resources", func(w http.ResponseWriter, r *http.Request) {
		limit := 100
		if raw := r.URL.Query().Get("limit"); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 1 || parsed > 500 {
				writeError(w, http.StatusBadRequest, "limit must be between 1 and 500")
				return
			}
			limit = parsed
		}
		items, err := resourceService.List(r.Context(), limit)
		if err != nil {
			logger.Error("list resources", "error", err)
			writeError(w, http.StatusInternalServerError, "could not list resources")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items})
	})
	mux.HandleFunc("POST /api/v1/resources", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		var input resources.CreateInput
		if err := decoder.Decode(&input); err != nil {
			writeError(w, http.StatusBadRequest, "request body must be a valid resource object")
			return
		}
		if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			writeError(w, http.StatusBadRequest, "request body must contain one JSON object")
			return
		}
		input.Kind = strings.TrimSpace(input.Kind)
		input.Name = strings.TrimSpace(input.Name)
		if input.Kind == "" || input.Name == "" || len(input.Kind) > 100 || len(input.Name) > 255 {
			writeError(w, http.StatusBadRequest, "kind and name are required (kind up to 100, name up to 255 characters)")
			return
		}
		created, err := resourceService.Create(r.Context(), input)
		if err != nil {
			logger.Error("create resource", "error", err)
			writeError(w, http.StatusInternalServerError, "could not create resource")
			return
		}
		writeJSON(w, http.StatusCreated, created)
	})
	return requestLogger(logger, mux)
}

func requestLogger(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		next.ServeHTTP(w, r)
		logger.Info("http request", "method", r.Method, "path", r.URL.Path, "duration", time.Since(started))
	})
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
