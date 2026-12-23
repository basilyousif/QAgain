package queue

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func request(handler http.Handler, method, path, contentType, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestInvalidSubmission(t *testing.T) {
	handler := Handler(Store{})
	for _, tc := range []struct {
		name, path, contentType, body string
		want                          int
	}{
		{"bad id", "/jobs/bad.id", "application/json", "{}", http.StatusBadRequest},
		{"content type", "/jobs/a", "text/plain", "{}", http.StatusUnsupportedMediaType},
		{"array payload", "/jobs/a", "application/json", `{"kind":"report","payload":[]}`, http.StatusBadRequest},
		{"extra field", "/jobs/a", "application/json", `{"kind":"report","payload":{},"status":"done"}`, http.StatusBadRequest},
		{"trailing JSON", "/jobs/a", "application/json", `{"kind":"report","payload":{}} {}`, http.StatusBadRequest},
		{"oversize", "/jobs/a", "application/json", `{"kind":"report","payload":{"big":"` + strings.Repeat("x", maxJobBody) + `"}}`, http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := request(handler, http.MethodPut, tc.path, tc.contentType, tc.body)
			if rec.Code != tc.want {
				t.Fatalf("got %d, want %d: %s", rec.Code, tc.want, rec.Body)
			}
		})
	}
}

func TestPostgresPersistence(t *testing.T) {
	db := openTestDB(t)
	handler := Handler(Store{DB: db})
	id := "test-" + rand.Text()
	path := "/jobs/" + id

	const payload = `{"kind":"report","payload":{"month":12,"year":2026}}`
	first := request(handler, http.MethodPut, path, "application/json", payload)
	if first.Code != http.StatusCreated || first.Header().Get("Location") != path {
		t.Fatalf("create: %d %s", first.Code, first.Body)
	}
	var created Job
	if err := json.Unmarshal(first.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.ID != id || created.Kind != "report" || created.Status != "pending" || created.CreatedAt.IsZero() {
		t.Fatalf("unexpected job: %+v", created)
	}

	reordered := `{"kind":"report","payload":{"year":2026,"month":12}}`
	again := request(handler, http.MethodPut, path, "application/json", reordered)
	if again.Code != http.StatusOK || !bytes.Equal(again.Body.Bytes(), first.Body.Bytes()) {
		t.Fatalf("retry: %d %s", again.Code, again.Body)
	}
	conflict := request(handler, http.MethodPut, path, "application/json", `{"kind":"report","payload":{"month":11}}`)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("conflict: %d %s", conflict.Code, conflict.Body)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	handler = Handler(Store{DB: openTestDB(t)})
	reopened := request(handler, http.MethodGet, path, "", "")
	if reopened.Code != http.StatusOK || !bytes.Equal(reopened.Body.Bytes(), first.Body.Bytes()) {
		t.Fatalf("read after reconnect: %d %s", reopened.Code, reopened.Body)
	}
	missing := request(handler, http.MethodGet, "/jobs/missing-"+id, "", "")
	if missing.Code != http.StatusNotFound {
		t.Fatalf("missing read: %d %s", missing.Code, missing.Body)
	}
}

func TestConcurrentSubmission(t *testing.T) {
	handler := Handler(Store{DB: openTestDB(t)})
	path := "/jobs/test-" + rand.Text()
	const callers = 12
	results := make(chan *httptest.ResponseRecorder, callers)
	for range callers {
		go func() {
			results <- request(handler, http.MethodPut, path, "application/json", `{"kind":"report","payload":{}}`)
		}()
	}
	created := 0
	for range callers {
		rec := <-results
		switch rec.Code {
		case http.StatusCreated:
			created++
		case http.StatusOK:
		default:
			t.Errorf("concurrent submission: %d %s", rec.Code, rec.Body)
		}
	}
	if created != 1 {
		t.Fatalf("got %d jobs created, want one", created)
	}
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to run PostgreSQL integration tests")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	return db
}
