package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestEndpoints(t *testing.T) {
	var ready atomic.Bool
	handler := newHandler(&ready)
	for _, tc := range []struct {
		method string
		path   string
		ready  bool
		status int
		body   string
	}{
		{http.MethodGet, "/health", false, http.StatusOK, "ok\n"},
		{http.MethodGet, "/ready", false, http.StatusServiceUnavailable, "not ready\n"},
		{http.MethodGet, "/ready", true, http.StatusOK, "ready\n"},
		{http.MethodGet, "/ready", false, http.StatusServiceUnavailable, "not ready\n"},
		{http.MethodPost, "/health", true, http.StatusMethodNotAllowed, "Method Not Allowed\n"},
		{http.MethodGet, "/missing", true, http.StatusNotFound, "404 page not found\n"},
		{http.MethodGet, "/health/extra", true, http.StatusNotFound, "404 page not found\n"},
	} {
		t.Run(tc.method+tc.path+tc.body, func(t *testing.T) {
			ready.Store(tc.ready)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(tc.method, tc.path, nil))
			if response.Code != tc.status || response.Body.String() != tc.body {
				t.Fatalf("got %d %q, want %d %q", response.Code, response.Body.String(), tc.status, tc.body)
			}
		})
	}

	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("unexpected metrics response: %d %s", response.Code, response.Header())
	}
	for _, metric := range []string{
		"go_goroutines ", "process_start_time_seconds ",
		`http_requests_total{code="200",method="get"} 2`,
		`http_requests_total{code="503",method="get"} 2`,
		`http_request_duration_seconds_count{method="get"} 6`,
	} {
		if !strings.Contains(response.Body.String(), metric) {
			t.Errorf("metrics missing %q", metric)
		}
	}
}
