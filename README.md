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

The adapter listens on port 8080, handles SIGINT/SIGTERM, and allows up to 10 seconds for active requests to finish. Readiness currently checks only this process; add downstream checks when integrations exist. Each request produces a JSON log with method, path, and duration. Logs are emitted to stdout for collection by the container runtime; no log ingestion or forwarding backend is configured.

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
