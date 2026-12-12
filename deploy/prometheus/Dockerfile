FROM prom/prometheus:v3.13.7
COPY prometheus.yml /etc/prometheus/prometheus.yml
RUN promtool check config /etc/prometheus/prometheus.yml
# Railway mounts persistent volumes as root-owned directories.
USER 0:0
EXPOSE 9090
CMD ["--config.file=/etc/prometheus/prometheus.yml", "--storage.tsdb.path=/prometheus", "--storage.tsdb.retention.time=15d", "--storage.tsdb.retention.size=800MB", "--web.listen-address=0.0.0.0:9090"]
