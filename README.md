# frnkstn-metric

A Go `net/http` adapter with JSON logs on stdout and Prometheus metrics.

Run the full stack:

```sh
docker compose up --build
```

Or run the adapter locally with Go 1.27:

```sh
go run .
```

| Endpoint | Behavior |
| --- | --- |
| `GET /metrics` | Prometheus Go/process metrics, HTTP request counts by method/status, and request duration histograms by method. |
| `GET /health` | `200 ok` while the HTTP server is responding. |
| `GET /ready` | `200 ready` during normal operation; `503 not ready` when shutdown begins. |

The extractor polls `localhost:$APP_PORT` over plaintext gRPC every 30 seconds, with a 10-second timeout per snapshot. Set `APP_PORT`, `APP_LOG`, `SEARCH_PORT`, `SEARCH_LOG`, and `LOGS_TOKEN` in the environment or an optional `.env` file. `LOGS_TOKEN` must match the API server's token and is sent as `authorization: Bearer <token>` on each log request. Startup fails if it is missing. Compose passes these variables into the adapter container. Only the app gRPC source is currently polled. The protocol selects the log file on the server; the adapter does not pass `APP_LOG` or `SEARCH_LOG` to it.

`/metrics` also exposes `extractor_up`, `extractor_last_success_timestamp_seconds`, `extractor_next_offset`, and `extractor_log_bytes`. Each gauge reads the cached state under its RW lock. Failed requests preserve the last successful snapshot and offset, set `extractor_up` to zero, and log the error. Successful snapshots consume all chunks through EOF before publishing state; raw log contents are not exposed as Prometheus metrics.

The adapter listens on port 8080, handles SIGINT/SIGTERM, and allows up to 10 seconds for active requests to finish. Readiness currently checks only this process; add downstream checks when integrations exist. Each request produces a JSON log with method, path, and duration. Adapter logs are emitted to stdout for collection by the container runtime. Fetched log snapshots are cached in memory; no forwarding backend is configured.

Prometheus is available at http://localhost:9090 and scrapes `adapter:8080`, itself, and `node-exporter:9100` every 15 seconds. The targets use Compose service names, so the supplied `prometheus.yml` is intended for the Compose stack. Grafana is available at http://localhost:3000; add `http://prometheus:9090` as its Prometheus data source. The existing Node Exporter service uses container defaults and is not configured for full host monitoring.

The endpoints have no authentication. Keep them on a trusted network or protect them at your ingress. The existing Compose Grafana password is `admin`; change it before exposing the stack.

Checks:

```sh
go test -race ./...
go vet ./...
docker compose config --quiet
docker compose run --rm --no-deps --entrypoint promtool prometheus check config /etc/prometheus/prometheus.yml
```

Metrics use the [official Prometheus Go client](https://prometheus.io/docs/guides/go-application/), and scrape jobs follow the [Prometheus configuration format](https://prometheus.io/docs/prometheus/latest/configuration/configuration/).
