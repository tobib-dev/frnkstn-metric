package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	logsv1 "github.com/tobib-dev/frnkstn-proto/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

type config struct {
	appPort    string
	appLog     string
	searchPort string
	searchLog  string
	logsToken  string
}

type appData struct {
	nextOffset int64
	logData    []byte
}

type metricState struct {
	mu          sync.RWMutex
	data        appData
	lastSuccess time.Time
	lastErr     error
}

func newMetricState() *metricState {
	return &metricState{data: appData{nextOffset: 0}}
}

func newGRPCClient(target string) (*grpc.ClientConn, error) {
	// shortcut: plaintext is limited to loopback; use TLS before connecting to remote servers.
	return grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func newHandler(ready *atomic.Bool, state *metricState) http.Handler {
	registry := prometheus.NewRegistry()
	for _, metric := range []struct {
		name  string
		help  string
		value func() float64
	}{
		{
			"extractor_up",
			"Whether the latest extraction completed successfully.",
			func() float64 {
				if state.lastErr == nil && !state.lastSuccess.IsZero() {
					return 1
				}
				return 0
			},
		},
		{
			"extractor_last_success_timestamp_seconds",
			"Unix timestamp of the last successful extraction, or zero.",
			func() float64 {
				if state.lastSuccess.IsZero() {
					return 0
				}
				return float64(state.lastSuccess.Unix())
			},
		},
		{
			"extractor_next_offset",
			"Offset for the next log extraction.",
			func() float64 { return float64(state.data.nextOffset) },
		},
		{
			"extractor_log_bytes",
			"Bytes cached from the latest successful log snapshot.",
			func() float64 { return float64(len(state.data.logData)) },
		},
	} {
		registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: metric.name, Help: metric.help,
		}, func() float64 {
			state.mu.RLock()
			defer state.mu.RUnlock()
			return metric.value()
		}))
	}
	requests := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total HTTP requests by response code and method.",
		},
		[]string{"code", "method"},
	)
	duration := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request duration in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method"},
	)
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(
			collectors.ProcessCollectorOpts{}),
		requests, duration)

	mux := http.NewServeMux()
	mux.Handle(
		"GET /metrics",
		promhttp.HandlerFor(
			registry,
			promhttp.HandlerOpts{}),
	)
	mux.HandleFunc(
		"GET /health",
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte("ok\n"))
		})
	// shortcut: readiness checks only this process; add dependency probes when downstream adapters exist.
	mux.HandleFunc(
		"GET /ready",
		func(w http.ResponseWriter, r *http.Request) {
			if !ready.Load() {
				http.Error(w, "not ready", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte("ready\n"))
		})

	instrumented := promhttp.InstrumentHandlerDuration(
		duration,
		promhttp.InstrumentHandlerCounter(requests, mux))
	return http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			instrumented.ServeHTTP(w, r)
			slog.Info(
				"http request", "method", r.Method, "path", r.URL.Path,
				"duration_seconds", time.Since(start).Seconds())
		})
}

func (cfg *config) runExtractor(
	ctx context.Context,
	state *metricState,
	duration time.Duration,
) {
	conn, err := newGRPCClient("localhost:" + cfg.appPort)
	if err != nil {
		state.mu.Lock()
		state.lastErr = err
		state.mu.Unlock()
		slog.Error("create log client", "error", err)
		return
	}
	defer func() {
		if err := conn.Close(); err != nil {
			slog.Error("close log client", "error", err)
		}
	}()
	client := logsv1.NewLogsServiceClient(conn)
	for {
		if ctx.Err() != nil {
			return
		}
		err := extractLogs(ctx, client, state, cfg.logsToken)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.Error("extract logs", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(duration):
		}
	}
}

func extractLogs(
	ctx context.Context,
	client logsv1.LogsServiceClient,
	state *metricState,
	token string,
) (err error) {
	defer func() {
		if err != nil {
			state.mu.Lock()
			state.lastErr = err
			state.mu.Unlock()
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	state.mu.RLock()
	data := appData{nextOffset: state.data.nextOffset}
	state.mu.RUnlock()
	stream, err := client.GetLogs(
		ctx,
		&logsv1.GetLogsRequest{
			Offset: data.nextOffset,
		},
	)
	if err != nil {
		return fmt.Errorf("get logs: %w", err)
	}

	for {
		res, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("receive logs: %w", err)
		}
		if res.GetNextOffset() < 0 {
			return fmt.Errorf("receive logs: negative next offset %d", res.GetNextOffset())
		}
		data.nextOffset = res.GetNextOffset()
		data.logData = append(data.logData, res.GetData()...)
	}

	state.mu.Lock()
	state.data = data
	state.lastSuccess = time.Now()
	state.lastErr = nil
	state.mu.Unlock()
	return nil
}

func run() error {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := godotenv.Load(".env"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("load .env: %w", err)
	}
	appLog := os.Getenv("APP_LOG")
	appPort := os.Getenv("APP_PORT")
	searchLog := os.Getenv("SEARCH_LOG")
	searchPort := os.Getenv("SEARCH_PORT")
	logsToken := os.Getenv("LOG_TOKEN")
	var missing []string
	for _, name := range []string{"APP_PORT", "APP_LOG", "SEARCH_PORT", "SEARCH_LOG", "LOG_TOKEN"} {
		if os.Getenv(name) == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required environment variables: %s", strings.Join(missing, ", "))
	}
	cfg := config{
		appPort:    appPort,
		appLog:     appLog,
		searchPort: searchPort,
		searchLog:  searchLog,
		logsToken:  logsToken,
	}

	state := newMetricState()
	var wg sync.WaitGroup

	wg.Go(func() {
		cfg.runExtractor(ctx, state, 30*time.Second)
	})
	defer func() {
		stop()
		wg.Wait()
	}()
	var ready atomic.Bool
	server := &http.Server{
		Addr:              ":8080",
		Handler:           newHandler(&ready, state),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errCh := make(chan error, 1)
	ready.Store(true)
	go func() { errCh <- server.ListenAndServe() }()
	slog.Info("server starting", "address", server.Addr)
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		ready.Store(false)
		slog.Info("server shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return err
		}
		return <-errCh
	}
}

func main() {
	slog.SetDefault(
		slog.New(
			slog.NewJSONHandler(os.Stdout, nil),
		))
	if err := run(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("server failed", "error", err)
		os.Exit(1)
	}
}
