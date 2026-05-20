# Node Metrics Exporter

Per-node Prometheus exporter for Rocky Linux and Ubuntu nodes. It focuses on basic data collection and keeps aggregation, ranking, alerting, and trend analysis outside the exporter.

Default metric prefix is `node_ext`; change `metrics.prefix` in `configs/exporter.yaml` if it conflicts with existing metrics.

## Collectors

- `system`: CPU, iowait, memory, swap, load, uptime, process count, zombie process count.
- `network`: per-interface counters and byte rates.
- `filesystem`: mounted filesystem capacity, inode usage, readonly state.
- `checks`: optional file checks for existence, mtime, size, and change detection.
- `nvidia`: NVIDIA GPU metrics from `nvidia-smi`.
- `ipmi`: hardware sensors from `ipmitool sensor` or another configured mode.
- `slurm`: current node state from `scontrol show node`, running job count from `squeue`, and optional local Slurm job process metrics from `/proc`.
- `users`: aggregate login session count. User-level inactive account detection is intentionally not collected on compute nodes.
- `gpfs`: reserved in config for future implementation.

Each collector runs on its own interval and timeout. `/metrics` returns the latest cached values, so slow or failed collectors do not block Prometheus scrapes.

## Build

```bash
make build
```

The binary is written to `bin/node-metrics-exporter`.

Static Linux build:

```bash
make build-linux
```

Prebuilt Linux amd64 binary is tracked under `dist/`:

```bash
install -m 0755 dist/node-metrics-exporter-linux-amd64 /usr/local/bin/node-metrics-exporter
sha256sum -c dist/sha256sums.txt
```

## Run

```bash
./bin/node-metrics-exporter --config configs/exporter.yaml
```

Run one collection cycle, print all metrics to stdout, and exit:

```bash
./bin/node-metrics-exporter --config configs/exporter.yaml --print-metrics
```

Metrics endpoint:

```text
http://localhost:9108/metrics
```

Health endpoint:

```text
http://localhost:9108/healthz
```

## Install with systemd

```bash
sudo install -m 0755 bin/node-metrics-exporter /usr/local/bin/node-metrics-exporter
sudo mkdir -p /etc/node-metrics-exporter
sudo install -m 0644 configs/exporter.yaml /etc/node-metrics-exporter/exporter.yaml
sudo install -m 0644 packaging/systemd/node-metrics-exporter.service /etc/systemd/system/node-metrics-exporter.service
sudo systemctl daemon-reload
sudo systemctl enable --now node-metrics-exporter
```

## Prometheus

```yaml
- job_name: node-metrics-exporter
  static_configs:
    - targets:
        - node01:9108
        - node02:9108
```

## Notes

- `nvidia` collector requires `nvidia-smi`.
- `ipmi` collector requires `ipmitool` and sufficient permissions.
- `slurm` collector requires `scontrol` and `squeue` on each node.
- Per-process Slurm metrics identify processes through `SLURM_JOB_ID` or `SLURM_JOBID` in `/proc/<pid>/environ`.
- Per-process network bandwidth is not available from procfs; use cgroup/eBPF integration for that in a later version.
