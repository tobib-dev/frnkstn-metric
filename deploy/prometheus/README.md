# Railway Prometheus

The Go adapter exposes scrape data at `/metrics`. Its `/` and `/prometheus`
paths return 404; it does not implement the Prometheus query API used by Grafana.

Deploy this directory as a separate Railway service named `prometheus` in the
adapter's project and environment. Mount a persistent volume at `/prometheus`
and route its public domain to port 9090. The image validates its configuration
with `promtool` during the build. Retention is capped at 15 days or 800 MB of
blocks, whichever limit is reached first; allow additional space for the WAL.

```sh
railway up deploy/prometheus --path-as-root --service prometheus --environment production --ci
```

This service scrapes `frnkstn-metric.railway.internal:8080/metrics` over Railway's
private network. The root `prometheus.yml` instead lets the local Compose
Prometheus scrape the deployed adapter over its public HTTPS domain.

In Grafana, choose the Prometheus datasource and enter this Prometheus service's
public HTTPS base URL, without `/metrics` or `/prometheus`. Grafana running in
the same Railway environment can use `http://prometheus.railway.internal:9090`.
For the local Compose Grafana, use `http://prometheus:9090`.

Verify `/-/ready` returns 200 and query `up{job="adapter"}` through
`/api/v1/query`; its value should be 1. This service has no authentication;
its public domain exposes the query API and collected metrics.
