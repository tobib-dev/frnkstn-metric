package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	logsv1 "github.com/tobib-dev/frnkstn-proto/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestEndpoints(t *testing.T) {
	var ready atomic.Bool
	handler := newHandler(&ready, newMetricState())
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

type testLogsClient struct {
	logsv1.LogsServiceClient
	getLogs func(context.Context, *logsv1.GetLogsRequest) (grpc.ServerStreamingClient[logsv1.GetLogsResponse], error)
}

func (c testLogsClient) GetLogs(ctx context.Context, request *logsv1.GetLogsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[logsv1.GetLogsResponse], error) {
	return c.getLogs(ctx, request)
}

type testLogsStream struct {
	grpc.ClientStream
	chunks []*logsv1.GetLogsResponse
	err    error
}

func (s *testLogsStream) Recv() (*logsv1.GetLogsResponse, error) {
	if len(s.chunks) != 0 {
		chunk := s.chunks[0]
		s.chunks = s.chunks[1:]
		return chunk, nil
	}
	if s.err != nil {
		return nil, s.err
	}
	return nil, io.EOF
}

func TestExtractLogs(t *testing.T) {
	failure := errors.New("upstream unavailable")
	for _, tc := range []struct {
		name       string
		chunks     []*logsv1.GetLogsResponse
		startErr   error
		receiveErr error
		wantOffset int64
		wantData   string
	}{
		{name: "complete snapshot", chunks: []*logsv1.GetLogsResponse{
			{Data: []byte("ab"), NextOffset: 6},
			{Data: []byte("cd"), NextOffset: 8},
		}, wantOffset: 8, wantData: "abcd"},
		{name: "empty snapshot", wantOffset: 4},
		{name: "get logs fails", startErr: failure, wantOffset: 4, wantData: "old"},
		{name: "partial stream fails", chunks: []*logsv1.GetLogsResponse{
			{Data: []byte("ab"), NextOffset: 6},
		}, receiveErr: failure, wantOffset: 4, wantData: "old"},
		{name: "canceled stream", receiveErr: context.Canceled, wantOffset: 4, wantData: "old"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previousSuccess := time.Unix(100, 0)
			state := &metricState{
				data:        appData{nextOffset: 4, logData: []byte("old")},
				lastSuccess: previousSuccess, lastErr: failure,
			}
			client := testLogsClient{getLogs: func(ctx context.Context, request *logsv1.GetLogsRequest) (grpc.ServerStreamingClient[logsv1.GetLogsResponse], error) {
				md, _ := metadata.FromOutgoingContext(ctx)
				if auth := md.Get("authorization"); len(auth) != 1 || auth[0] != "Bearer test-token" {
					t.Fatal("missing or incorrect bearer metadata")
				}
				if request.GetOffset() != 4 {
					t.Fatalf("request offset = %d, want 4", request.GetOffset())
				}
				if _, ok := ctx.Deadline(); !ok {
					t.Fatal("missing RPC deadline")
				}
				return &testLogsStream{chunks: tc.chunks, err: tc.receiveErr}, tc.startErr
			}}
			err := extractLogs(context.Background(), client, state, "test-token")
			wantErr := tc.startErr
			if wantErr == nil {
				wantErr = tc.receiveErr
			}
			if !errors.Is(err, wantErr) || !errors.Is(state.lastErr, wantErr) {
				t.Fatalf("returned error %v, stored error %v, want %v", err, state.lastErr, wantErr)
			}
			if state.data.nextOffset != tc.wantOffset || string(state.data.logData) != tc.wantData {
				t.Fatalf("unexpected cached data: %+v", state.data)
			}
			if wantErr != nil && !state.lastSuccess.Equal(previousSuccess) {
				t.Fatal("failed extraction changed last successful timestamp")
			}
			if wantErr == nil && !state.lastSuccess.After(previousSuccess) {
				t.Fatal("successful extraction did not update timestamp")
			}
		})
	}
}

func TestExtractorMetrics(t *testing.T) {
	state := newMetricState()
	var ready atomic.Bool
	handler := newHandler(&ready, state)
	check := func(metrics ...string) {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if response.Code != http.StatusOK {
			t.Fatalf("metrics status = %d", response.Code)
		}
		for _, metric := range metrics {
			if !strings.Contains(response.Body.String(), metric+"\n") {
				t.Errorf("missing metric %q", metric)
			}
		}
	}
	check("extractor_up 0", "extractor_last_success_timestamp_seconds 0", "extractor_next_offset 0", "extractor_log_bytes 0")
	state.mu.Lock()
	state.data = appData{nextOffset: 12, logData: []byte("logs")}
	state.lastSuccess = time.Unix(123, 0)
	state.mu.Unlock()
	check("extractor_up 1", "extractor_last_success_timestamp_seconds 123", "extractor_next_offset 12", "extractor_log_bytes 4")
	state.mu.Lock()
	state.lastErr = errors.New("upstream unavailable")
	state.mu.Unlock()
	check("extractor_up 0", "extractor_last_success_timestamp_seconds 123", "extractor_next_offset 12", "extractor_log_bytes 4")

	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 100 {
			state.mu.Lock()
			state.data.nextOffset = int64(i)
			state.data.logData = []byte("updated")
			state.lastSuccess = time.Now()
			state.lastErr = nil
			state.mu.Unlock()
		}
	})
	for range 20 {
		check()
	}
	wg.Wait()
}

func TestExtractLogsRejectsNegativeOffset(t *testing.T) {
	state := newMetricState()
	client := testLogsClient{getLogs: func(context.Context, *logsv1.GetLogsRequest) (grpc.ServerStreamingClient[logsv1.GetLogsResponse], error) {
		return &testLogsStream{chunks: []*logsv1.GetLogsResponse{{NextOffset: -1}}}, nil
	}}
	err := extractLogs(context.Background(), client, state, "test-token")
	if err == nil || state.lastErr == nil || !state.lastSuccess.IsZero() || state.data.nextOffset != 0 {
		t.Fatalf("invalid offset was not rejected: error=%v, state=%+v", err, state)
	}
}

func TestExtractLogsInheritsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	client := testLogsClient{getLogs: func(ctx context.Context, _ *logsv1.GetLogsRequest) (grpc.ServerStreamingClient[logsv1.GetLogsResponse], error) {
		return nil, ctx.Err()
	}}
	if err := extractLogs(ctx, client, newMetricState(), "test-token"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want parent cancellation", err)
	}
}

func TestRunRequiresLogsToken(t *testing.T) {
	for _, name := range []string{"APP_PORT", "APP_LOG", "SEARCH_PORT", "SEARCH_LOG"} {
		t.Setenv(name, "test-value")
	}
	t.Setenv("LOGS_TOKEN", "")
	if err := run(); err == nil || err.Error() != "missing required environment variables: LOGS_TOKEN" {
		t.Fatalf("got %v, want missing LOGS_TOKEN error", err)
	}
	t.Setenv("APP_PORT", "")
	if err := run(); err == nil || err.Error() != "missing required environment variables: APP_PORT, LOGS_TOKEN" {
		t.Fatalf("got %v, want missing APP_PORT and LOGS_TOKEN error", err)
	}
}
