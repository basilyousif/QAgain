package queue

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"regexp"

	"github.com/jackc/pgx/v5/pgconn"
)

var jobName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

const maxJobBody = 64 << 10

func Handler(store Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /jobs/{id}", store.putJob)
	mux.HandleFunc("GET /jobs/{id}", store.getJob)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := store.DB.PingContext(r.Context()); err != nil {
			writeError(w, http.StatusServiceUnavailable, "database unavailable")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func (s Store) putJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !jobName.MatchString(id) {
		writeError(w, http.StatusBadRequest, "invalid job id")
		return
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "send application/json")
		return
	}

	var input struct {
		Kind    string          `json:"kind"`
		Payload json.RawMessage `json:"payload"`
	}

	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxJobBody))
	dec.DisallowUnknownFields()
	err = dec.Decode(&input)
	if err == nil {
		err = dec.Decode(new(json.RawMessage))
		if err == nil {
			err = errors.New("multiple JSON values")
		} else if errors.Is(err, io.EOF) {
			err = nil
		}
	}
	var bodyTooLarge *http.MaxBytesError
	if errors.As(err, &bodyTooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, "job body exceeds 64 KiB")
		return
	}
	if err != nil || !jobName.MatchString(input.Kind) || !bytes.HasPrefix(bytes.TrimSpace(input.Payload), []byte("{")) {
		writeError(w, http.StatusBadRequest, "send a valid job kind and a JSON object payload")
		return
	}

	job, created, err := s.Put(r.Context(), id, input.Kind, input.Payload)
	var pgError *pgconn.PgError
	switch {
	case errors.Is(err, ErrConflict):
		writeError(w, http.StatusConflict, "id already belongs to a different job")
	case errors.As(err, &pgError) && len(pgError.Code) >= 2 && pgError.Code[:2] == "22":
		writeError(w, http.StatusBadRequest, "payload contains a value PostgreSQL cannot store")
	case err != nil:
		slog.Error("store job", "job_id", id, "error", err)
		writeError(w, http.StatusInternalServerError, "could not store job")
	case created:
		w.Header().Set("Location", "/jobs/"+id)
		writeJSON(w, http.StatusCreated, job)
	default:
		writeJSON(w, http.StatusOK, job)
	}
}

func (s Store) getJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !jobName.MatchString(id) {
		writeError(w, http.StatusBadRequest, "invalid job id")
		return
	}
	job, err := s.Get(r.Context(), id)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		writeError(w, http.StatusNotFound, "job not found")
	case err != nil:
		slog.Error("read job", "job_id", id, "error", err)
		writeError(w, http.StatusInternalServerError, "could not read job")
	default:
		writeJSON(w, http.StatusOK, job)
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Error("write response", "error", err)
	}
}
