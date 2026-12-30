package httpd

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/openGemini/openGemini/lib/util/lifted/influx/influxql"
)

func newSmartQueryRequest(t *testing.T, query, db, rp string) (*influxql.Query, *http.Request) {
	t.Helper()
	q, err := influxql.ParseQuery(query)
	if err != nil {
		t.Fatalf("parse query: %v", err)
	}
	values := url.Values{}
	values.Set("q", query)
	if db != "" {
		values.Set("db", db)
	}
	if rp != "" {
		values.Set("rp", rp)
	}
	r := httptest.NewRequest("POST", "http://localhost/query", strings.NewReader(values.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if err := r.ParseForm(); err != nil {
		t.Fatalf("parse form: %v", err)
	}
	return q, r
}

func TestIsSmartQueryRejectsUnboundedQueries(t *testing.T) {
	h := &Handler{}
	for _, query := range []string{
		"SELECT f1 FROM tab",
		"SELECT count(f1) FROM tab",
		"SELECT f1 FROM tab WHERE f1 > 0",
	} {
		q, r := newSmartQueryRequest(t, query, "db0", "")
		if _, ok := h.IsSmartQuery(q, r); ok {
			t.Errorf("expected %q to fall back to the regular query path", query)
		}
	}
}

func TestIsSmartQueryKeepsQualifiedSourceAndTimeRange(t *testing.T) {
	h := &Handler{}
	query := "SELECT count(f1) FROM db0.autogen.tab WHERE (host = 'a') AND time >= '2026-01-01T00:00:00Z' AND time < '2026-01-02T00:00:00Z'"
	q, r := newSmartQueryRequest(t, query, "", "")
	stmt, ok := h.IsSmartQuery(q, r)
	if !ok {
		t.Fatalf("expected time-bounded qualified query to use smart path")
	}
	if stmt.Source.Database != "db0" || stmt.Source.RetentionPolicy != "autogen" {
		t.Fatalf("lost qualified source: %+v", stmt.Source)
	}
}
