# Node / Cluster Metrics Exporter

面向 Rocky Linux / Ubuntu HPC 集群的 Prometheus exporter。仓库提供两个二进制：

- `node-metrics-exporter`：部署在每个计算节点，只采集本机事实，默认前缀 `node_ext`。
- `cluster-metrics-exporter`：部署在管理节点、登录节点或 Slurm controller 附近，采集集群全局事实，默认前缀 `cluster_ext`。

设计目标是 exporter 只做基础数据采集和轻量标准化，不在 exporter 内做 TOP、趋势、汇总分析或告警判断。这些逻辑优先放到 Prometheus recording rules、Grafana 或后续服务端逻辑里。

## 当前能力

- 节点侧 collector：系统、网络、磁盘、PSI、vmstat、sockstat、精简 ethtool、netstat、textfile、文件系统、文件检查、systemd 服务、InfiniBand、EDAC、PCIe AER、可选 netdev sysfs statistics、NVIDIA GPU、IPMI、本机 Slurm 进程、用户登录、本机 GPFS 挂载事实。
- 集群侧 collector：Slurm 全局 job/node 状态、Slurm accounting OOM 查询、GPFS perfmon API IO 指标。
- 每个 collector 有独立的 `enabled`、`interval`、`timeout`。
- Prometheus 抓取 `/metrics` 时只返回缓存值，不在抓取路径里执行慢命令。
- 某个 collector 失败不会影响 exporter 主进程，也不会影响其他 collector。
- 支持前台运行，也支持一次性采集并打印所有 metrics。

## 构建

本机构建：

```bash
make build
```

生成：

```text
bin/node-metrics-exporter
bin/cluster-metrics-exporter
```

Linux amd64 静态二进制：

```bash
make build-linux
```

仓库里也跟随提交了预编译版本：

```text
dist/node-metrics-exporter-linux-amd64
dist/cluster-metrics-exporter-linux-amd64
dist/sha256sums.txt
```

校验：

```bash
sha256sum -c dist/sha256sums.txt
```

## 运行

前台运行 HTTP exporter：

```bash
./dist/node-metrics-exporter-linux-amd64 --config configs/node.yaml
./dist/cluster-metrics-exporter-linux-amd64 --config configs/cluster.yaml
```

不指定配置文件时，默认尝试读取：

```text
node-metrics-exporter: configs/node.yaml
cluster-metrics-exporter: configs/cluster.yaml
```

如果该文件不存在，会使用程序内置默认配置启动。

一次性采集并打印所有指标，然后退出：

```bash
./dist/node-metrics-exporter-linux-amd64 --config configs/node.yaml --print-metrics
./dist/cluster-metrics-exporter-linux-amd64 --config configs/cluster.yaml --print-metrics
```

诊断采集模式会实际执行一次所有已启用 collector，stderr 输出每个 collector 的耗时、指标数量、错误和外部命令列表，stdout 输出本次采集到的 Prometheus metrics：

```bash
./dist/node-metrics-exporter-linux-amd64 --config configs/node.yaml --diagnose
./dist/cluster-metrics-exporter-linux-amd64 --config configs/cluster.yaml --diagnose
```

只诊断某一个或几个 collector：

```bash
./dist/node-metrics-exporter-linux-amd64 --config configs/node.yaml --diagnose --diagnose-collector nvidia
./dist/cluster-metrics-exporter-linux-amd64 --config configs/cluster.yaml --diagnose --diagnose-collector gpfs_api,gpfs_api_quota,slurm_global
```

如果需要同时查看外部命令的原始输出，可以加 `--diagnose-command-output`，输出会按命令截断，避免终端刷屏：

```bash
./dist/node-metrics-exporter-linux-amd64 --config configs/node.yaml --diagnose --diagnose-command-output
```

配置工具模式：

```bash
# 生成默认配置。目标文件已存在时会拒绝覆盖
./dist/node-metrics-exporter-linux-amd64 --config /etc/node-metrics-exporter/node.yaml --config-init
./dist/cluster-metrics-exporter-linux-amd64 --config /etc/node-metrics-exporter/cluster.yaml --config-init

# 校验配置
./dist/node-metrics-exporter-linux-amd64 --config /etc/node-metrics-exporter/node.yaml --config-check

# 打印合并后的配置
./dist/node-metrics-exporter-linux-amd64 --config /etc/node-metrics-exporter/node.yaml --config-print

# 进入交互式配置菜单，不启动 HTTP 服务，不占用端口
./dist/node-metrics-exporter-linux-amd64 --config /etc/node-metrics-exporter/node.yaml --config-ui

# 使用 $EDITOR 直接编辑 YAML，退出编辑器后自动校验
./dist/node-metrics-exporter-linux-amd64 --config /etc/node-metrics-exporter/node.yaml --config-edit
```

交互式配置菜单使用数字/字母输入，适合普通 SSH 终端和最小化系统环境。列表类配置支持 `a` 添加、`e` 编辑、`d` 删除；字符串字段如果需要清空，输入 `!clear`。方向键菜单暂未启用，避免 raw terminal 模式在不同终端和非交互环境下带来兼容性问题。

`--config-ui` 保存时会先备份原文件，备份文件格式类似：

```text
/etc/node-metrics-exporter/exporter.yaml.bak.20260520-170000
```

接口：

```text
http://localhost:9108/metrics
http://localhost:9108/healthz
http://localhost:9109/metrics
http://localhost:9109/healthz
```

## 节点侧和集群侧职责

节点侧适合采集低成本、本机可观测的数据：

- `/proc`、`/sys`、`statfs`、本机 systemd、本机 IPMI、本机 GPU。
- 当前节点上的 Slurm job/process 事实，例如 PID、CPU、RSS、IO、GPU 显存。
- 本机挂载是否存在、关键文件是否变化。

集群侧适合采集全局、权威、容易对控制面造成压力的数据：

- Slurm 全局 job 列表、job state、job 用户、partition、申请 CPU/内存/GRES。
- Slurm 全局 node 状态。
- GPFS perfmon API、用户静态信息、accounting/cost 原始事实。

残留任务进程建议通过 Prometheus 组合判断：节点侧输出“本机还有 job_id 的进程”，集群侧输出“Slurm 当前认为哪些 job 正在运行”。例如：

```promql
node_ext_slurm_job_processes > 0
unless on(job_id)
cluster_ext_slurm_job_state{state="running"} == 1
```

为了减少瞬时误报，可以在告警规则里加时间窗口，例如持续 5 分钟再报警。

## 监控总览与默认分组

所有 collector 都在后台按自己的 `interval` 采集并写入本地缓存，Prometheus 抓取各 endpoint 时只读取缓存。`groups` 用于配置组合 endpoint，例如 `/metrics/fast`、`/metrics/slow`、`/metrics/jobs`；每个启用的 collector 也会自动生成 `/metrics/collectors/<collector>` 独立路径。

节点侧默认 endpoint：

```text
/metrics/fast -> groups: [fast]
/metrics/slow -> groups: [slow]
/metrics/jobs -> groups: [jobs]
```

节点侧 collector：

| collector | 默认状态 | 默认采集间隔 | 默认 timeout | 默认 group | 监控内容 | 建议 Prometheus 抓取 |
| --- | --- | ---: | ---: | --- | --- | --- |
| `system` | 启用 | `10s` | `3s` | `fast` | CPU、内存、负载、进程数、swap、uptime | `15s-30s` |
| `network` | 启用 | `10s` | `3s` | `fast` | 网卡收发字节、错误、丢包、速率估算 | `15s-30s` |
| `diskstats` | 启用 | `30s` | `3s` | `fast` | 块设备读写、IO 时间、队列中 IO | `30s-60s` |
| `pressure` | 启用 | `30s` | `3s` | `fast` | CPU/内存/IO PSI pressure | `30s-60s` |
| `vmstat` | 启用 | `30s` | `3s` | `fast` | major fault、swap、OOM kill、kswapd 等 | `30s-60s` |
| `sockstat` | 启用 | `30s` | `3s` | `fast` | TCP/UDP/socket 使用量 | `30s-60s` |
| `ethtool` | 启用 | `1m` | `5s` | `fast` | 网卡 driver、carrier、speed、duplex | `1m-5m` |
| `netstat` | 启用 | `30s` | `3s` | `fast` | TCP 重传、连接数、IP discard | `30s-60s` |
| `filesystem` | 启用 | `30s` | `5s` | `fast` | 文件系统容量、inode、只读状态、挂载存在性 | `30s-60s` |
| `ib` | 启用 | `30s` | `5s` | `fast` | InfiniBand HCA/port 状态 | `30s-60s` |
| `nvidia` | 启用 | `30s` | `10s` | `fast` | GPU 利用率、显存、温度、功率、GPU 进程 | `30s` |
| `textfile` | 默认关闭 | `1m` | `5s` | `slow` | 读取 node_exporter textfile 目录中的 `.prom` | `1m-5m` |
| `checks` | 默认关闭 | `1m` | `5s` | `slow` | 自定义文件存在性、mtime、sha256 检测 | `1m-5m` |
| `services` | 启用 | `1m` | `5s` | `slow` | systemd 服务状态，例如 gpfs/slurmd/munge | `1m-5m` |
| `edac` | 启用 | `5m` | `5s` | `slow` | EDAC 内存 CE/UE 错误 | `5m-10m` |
| `pcie_aer` | 启用 | `5m` | `10s` | `slow` | PCIe AER correctable 错误计数和变化 | `5m-10m` |
| `netdev_stats` | 默认关闭 | `1m` | `5s` | `slow` | `/sys/class/net/*/statistics` 细分错误项 | `1m-5m` |
| `oom` | 默认关闭 | `5m` | `10s` | `slow` | journal/dmesg 中 OOM 事件 | `5m-10m` |
| `ipmi` | 启用 | `10m` | `30s` | `slow` | IPMI 温度、风扇、电压、功率、硬件状态 | `10m-30m` |
| `users` | 启用 | `5m` | `10s` | `slow` | 当前登录会话，僵尸进程开关默认关闭 | `5m-10m` |
| `gpfs` | 默认关闭 | `1m` | `10s` | `slow` | 本机 GPFS `mmpmon fs_io_s` 和 `loc_io_s` 读写吞吐、remote/local 归因和 IOPS | `1m-5m` |
| `slurm` | 启用 | `30s` | `10s` | `jobs` | 当前节点 Slurm job、cgroup、进程 CPU/RSS/IO、GPU 归属 | `30s-60s` |
| `slurm_program` | 启用 | `1m` | `10s` | `jobs` | 本机运行 job 的程序分类和进程数 | `1m-5m` |

集群侧默认 endpoint：

```text
/metrics/cluster -> groups: [cluster]
/metrics/slow -> groups: [slow]
```

集群侧 collector：

| collector | 默认状态 | 默认采集间隔 | 默认 timeout | 默认 group | 监控内容 | 建议 Prometheus 抓取 |
| --- | --- | ---: | ---: | --- | --- | --- |
| `slurm_global` | 启用 | `1m` | `15s` | `cluster` | Slurm 全局 job/node 状态、用户、partition、资源申请 | `1m-5m` |
| `slurm_acct` | 启用 | `5m` | `30s` | `cluster` | Slurm accounting 中完成/失败/取消/超时/OOM 等终态任务 | `5m-15m` |
| `ib_switch_ports` | 默认关闭 | `1m` | `2s` | `cluster` | 从交换机 PMA counter 采集指定节点真实 IB 物理端口速率 | `30s-60s` |
| `gpfs_api` | 默认关闭 | `30s` | `20s` | `cluster` | GPFS perfmon IO/latency | `30s-60s` |
| `gpfs_api_management` | 随 `gpfs_api.management.enabled` | `5m` | `20s` | `cluster` | GPFS filesystem、fileset、pool 信息 | `5m-15m` |
| `gpfs_api_recovery_groups` | 随 `gpfs_api.recovery_groups.enabled` | `5m` | `30s` | `cluster` | GPFS recovery group 容量和健康概览 | `5m-15m` |
| `gpfs_api_physical_disks` | 随 `gpfs_api.physical_disks.enabled` | `10m` | `2m` | `cluster` | GPFS pdisk 健康、容量、IO、错误计数 | `10m-30m` |
| `gpfs_api_quota` | 随 `gpfs_api.quota.enabled` | `24h` | `2m` | `cluster` | GPFS quota，支持 UID/GID 名称映射缓存 | `12h-24h` |
| `services` | 默认关闭 | `1m` | `5s` | `slow` | 管理节点 systemd 服务状态 | `1m-5m` |
| `textfile` | 默认关闭 | `1m` | `5s` | `slow` | 管理节点 textfile 指标 | `1m-5m` |
| `checks` | 默认关闭 | `1m` | `5s` | `slow` | 管理节点文件检测 | `1m-5m` |

建议生产环境优先使用分组 endpoint 或单 collector endpoint，避免同时抓 `/metrics` 和拆分后的路径，否则同一指标会重复进入 Prometheus。

## systemd 安装

```bash
sudo install -m 0755 dist/node-metrics-exporter-linux-amd64 /usr/local/bin/node-metrics-exporter
sudo install -m 0755 dist/cluster-metrics-exporter-linux-amd64 /usr/local/bin/cluster-metrics-exporter
sudo mkdir -p /etc/node-metrics-exporter
sudo install -m 0644 configs/node.yaml /etc/node-metrics-exporter/node.yaml
sudo install -m 0644 configs/cluster.yaml /etc/node-metrics-exporter/cluster.yaml
sudo install -m 0644 packaging/systemd/node-metrics-exporter.service /etc/systemd/system/node-metrics-exporter.service
sudo install -m 0644 packaging/systemd/cluster-metrics-exporter.service /etc/systemd/system/cluster-metrics-exporter.service
sudo systemctl daemon-reload
sudo systemctl enable --now node-metrics-exporter
# 在管理节点或登录节点启用：
sudo systemctl enable --now cluster-metrics-exporter
```

## Prometheus 示例

```yaml
- job_name: node-metrics-exporter
  static_configs:
    - targets:
        - node01:9108
        - node02:9108

- job_name: node-metrics-exporter-ipmi
  metrics_path: /metrics/collectors/ipmi
  scrape_interval: 10m
  static_configs:
    - targets:
        - node01:9108
        - node02:9108

- job_name: node-metrics-exporter-jobs
  metrics_path: /metrics/jobs
  scrape_interval: 30s
  static_configs:
    - targets:
        - node01:9108
        - node02:9108

- job_name: cluster-metrics-exporter
  static_configs:
    - targets:
        - mgmt01:9109
```

`/metrics` 输出所有已启用 collector 的缓存指标，兼容最简单的 Prometheus 配置。为了减少 Prometheus 侧采集、传输和存储压力，HTTP 服务还会自动为每个已启用 collector 注册独立路径：

```text
/metrics/collectors/system
/metrics/collectors/network
/metrics/collectors/ipmi
/metrics/collectors/slurm
/metrics/collectors/gpfs_api
/metrics/collectors/gpfs_api_quota
/metrics/collectors/gpfs_api_physical_disks
```

这些路径只读取 exporter 内存缓存，不会在 HTTP 请求路径上执行 `ipmitool`、`squeue`、`nvidia-smi` 或 GPFS API 请求。实际采集仍由 exporter 后台按各 collector 的 `interval` 更新，所以可以让 Prometheus 高频抓 `/metrics/collectors/gpfs_api`，低频抓 `/metrics/collectors/gpfs_api_quota`、`/metrics/collectors/gpfs_api_physical_disks`。

## 配置总览

完整配置文件在：

```text
configs/node.yaml
configs/cluster.yaml
```

### server

```yaml
server:
  listen: ":9108"
  metrics_path: "/metrics"
```

- `listen`：HTTP 监听地址。默认 `:9108`。
- `metrics_path`：Prometheus 抓取路径。默认 `/metrics`。

### metrics

```yaml
metrics:
  prefix: "node_ext"
  groups:
    fast:
      - system
      - network
      - diskstats
      - pressure
      - vmstat
      - sockstat
      - ethtool
      - netstat
      - filesystem
      - ib
      - nvidia
    slow:
      - textfile
      - checks
      - services
      - edac
      - pcie_aer
      - netdev_stats
      - oom
      - ipmi
      - users
    jobs:
      - slurm
      - slurm_program
  endpoints:
    - path: /metrics/fast
      groups:
        - fast
    - path: /metrics/slow
      groups:
        - slow
    - path: /metrics/ipmi
      collectors:
        - ipmi
```

- `prefix`：所有指标名前缀。最终格式为 `<prefix>_<metric_name>`。
- `groups`：自定义 collector 分组。endpoint 引用 `groups` 时会按这里的列表展开，因此可以把任意 collector 移到新的或已有的分组里。
- `groups.<name>`：该分组包含的 collector 名称列表。只会输出当前二进制中已注册且已启用的 collector；写入未启用的 collector 不会产生指标。
- `endpoints`：自定义 metrics 路径，用于把多个 collector 组合到一个 endpoint，或给单个 collector 起一个更短的路径。
- `endpoints[].path`：自定义 HTTP 路径，必须以 `/` 开头。
- `endpoints[].groups`：按 `metrics.groups` 中的分组选择 collector。节点侧默认分组为 `fast`、`slow`、`jobs`；服务端默认分组为 `cluster`、`slow`。
- `endpoints[].collectors`：按 collector 名称选择，例如 `system`、`network`、`ipmi`、`slurm`、`nvidia`、`gpfs_api`。

例如：

```text
node_ext_node_cpu_usage_ratio
```

默认自定义 endpoint：

```text
node-metrics-exporter: /metrics/fast /metrics/slow /metrics/jobs
cluster-metrics-exporter: /metrics/cluster /metrics/slow
```

每个 collector 的独立 endpoint 不需要写入配置，会根据启用状态自动生成，格式固定为 `/metrics/collectors/<collector>`。

## collector 通用参数

每个 collector 都支持：

```yaml
enabled: true
interval: 10s
timeout: 3s
```

- `enabled`：是否启用该 collector。
- `interval`：后台采集间隔。
- `timeout`：单次采集超时时间。

全局运行参数：

```yaml
runtime:
  collection_jitter_ratio: 0.1
```

- `collection_jitter_ratio`：常驻服务模式下的采集时间随机浮动比例。默认 `0.1`，表示每个 collector 首次采集会在 `0 ~ interval*10%` 内随机错开，后续间隔在 `interval ± 10%` 内随机浮动，避免大量节点同一时刻访问 Slurm、LDAP、GPFS API 等服务端。
- `--diagnose` 和 `--print-metrics` 是手动单次采集，不使用 jitter。

每个 collector 都会输出自身健康状态：

```text
node_ext_exporter_collector_up{collector="system"} 1
node_ext_exporter_collector_duration_seconds{collector="system"} 0.01
node_ext_exporter_collector_last_run_timestamp{collector="system"} 1710000000
node_ext_exporter_collector_last_success_timestamp{collector="system"} 1710000000
node_ext_exporter_collector_cache_age_seconds{collector="system"} 2
node_ext_exporter_collector_errors_total{collector="system"} 0
```

含义：

- `up`：该 collector 最近一次采集是否成功，成功为 `1`，失败为 `0`。
- `duration_seconds`：最近一次采集耗时。
- `last_run_timestamp`：最近一次采集尝试时间。
- `last_success_timestamp`：最近一次成功写入缓存的时间，未成功过时为 `0`。
- `cache_age_seconds`：当前缓存距离最近一次成功采集的秒数，未成功过时为 `-1`。
- `errors_total`：该 collector 累计失败次数。

## system collector

配置：

```yaml
system:
  enabled: true
  interval: 10s
  timeout: 3s
```

数据来源：

- `/proc/stat`
- `/proc/meminfo`
- `/proc/loadavg`
- `/proc/uptime`
- `/proc/<pid>/status`

采集内容：

```text
node_ext_node_cpu_usage_ratio
node_ext_node_cpu_iowait_ratio
node_ext_node_cpu_seconds_total{mode="user"}
node_ext_node_cpu_online_cores
node_ext_node_memory_total_bytes
node_ext_node_memory_free_bytes
node_ext_node_memory_available_bytes
node_ext_node_memory_buffers_bytes
node_ext_node_memory_cached_bytes
node_ext_node_memory_used_bytes
node_ext_node_memory_usage_ratio
node_ext_node_swap_total_bytes
node_ext_node_swap_used_bytes
node_ext_node_load1
node_ext_node_load5
node_ext_node_load15
node_ext_node_uptime_seconds
node_ext_node_processes_total
node_ext_node_processes_zombie
```

说明：

- CPU 使用率和 iowait 使用两次 `/proc/stat` 采样差值计算。
- `node_cpu_seconds_total` 是 `/proc/stat` 聚合 CPU 原始 counter，适合在 Prometheus 里用 `rate()` 自行计算。
- `node_cpu_online_cores` 是 `/proc/stat` 中在线 CPU 核数。
- zombie 只保留节点总数，不输出 UID 或用户名维度。
- 用户长期未登录状态不在计算节点判断，后续应从 LDAP、登录节点或 Slurm accounting 侧做。

## network collector

配置：

```yaml
network:
  enabled: true
  interval: 10s
  timeout: 3s
  exclude_interfaces:
    - "^lo$"
    - "^docker.*"
    - "^veth.*"
    - "^br-.*"
```

参数：

- `exclude_interfaces`：正则列表，匹配到的网卡不采集。

数据来源：

- `/proc/net/dev`

采集内容：

```text
node_ext_node_network_receive_bytes_total{device="ib0"}
node_ext_node_network_transmit_bytes_total{device="ib0"}
node_ext_node_network_receive_bytes_per_second{device="ib0"}
node_ext_node_network_transmit_bytes_per_second{device="ib0"}
node_ext_node_network_receive_errors_total{device="ib0"}
node_ext_node_network_transmit_errors_total{device="ib0"}
node_ext_node_network_receive_dropped_total{device="ib0"}
node_ext_node_network_transmit_dropped_total{device="ib0"}
```

说明：

- `*_total` 是系统累计计数。
- `*_per_second` 是 exporter 两次采集之间的差值速率。
- 当前是网卡级统计，不是进程级或作业级网络统计。

## node_exporter 精简子集

这些 collector 用来替代 node_exporter 中最常用、低维度、低压力的部分，默认只采白名单或少量关键指标。

### diskstats collector

配置：

```yaml
diskstats:
  enabled: true
  interval: 30s
  timeout: 3s
  include_devices: []
  exclude_devices:
    - "^loop.*"
    - "^ram.*"
    - "^dm-.*"
```

来源：

- `/proc/diskstats`

指标：

```text
node_ext_node_disk_reads_completed_total{device="nvme0n1"}
node_ext_node_disk_writes_completed_total{device="nvme0n1"}
node_ext_node_disk_read_bytes_total{device="nvme0n1"}
node_ext_node_disk_written_bytes_total{device="nvme0n1"}
node_ext_node_disk_read_time_seconds_total{device="nvme0n1"}
node_ext_node_disk_write_time_seconds_total{device="nvme0n1"}
node_ext_node_disk_io_now{device="nvme0n1"}
node_ext_node_disk_io_time_seconds_total{device="nvme0n1"}
node_ext_node_disk_weighted_io_time_seconds_total{device="nvme0n1"}
```

### pressure collector

配置：

```yaml
pressure:
  enabled: true
  interval: 30s
  timeout: 3s
  resources:
    - cpu
    - memory
    - io
```

来源：

- `/proc/pressure/cpu`
- `/proc/pressure/memory`
- `/proc/pressure/io`

指标：

```text
node_ext_node_pressure_avg10{resource="cpu",type="some"}
node_ext_node_pressure_avg60{resource="memory",type="full"}
node_ext_node_pressure_avg300{resource="io",type="some"}
node_ext_node_pressure_total_seconds{resource="io",type="full"}
```

### vmstat collector

配置：

```yaml
vmstat:
  enabled: true
  interval: 30s
  timeout: 3s
  fields:
    - pgmajfault
    - pswpin
    - pswpout
    - oom_kill
    - allocstall_normal
    - pgscan_kswapd
    - pgsteal_kswapd
```

来源：

- `/proc/vmstat`

指标名格式：

```text
node_ext_node_vmstat_pgmajfault
node_ext_node_vmstat_oom_kill
```

### sockstat collector

配置：

```yaml
sockstat:
  enabled: true
  interval: 30s
  timeout: 3s
```

来源：

- `/proc/net/sockstat`
- `/proc/net/sockstat6`

指标：

```text
node_ext_node_sockstat_sockets{ip_version="4",protocol="tcp",type="inuse"}
node_ext_node_sockstat_sockets{ip_version="4",protocol="tcp",type="tw"}
```

### ethtool collector

配置：

```yaml
ethtool:
  enabled: true
  interval: 60s
  timeout: 5s
  command: "ethtool"
  exclude_interfaces:
    - "^lo$"
    - "^docker.*"
    - "^veth.*"
    - "^br-.*"
  collect_stats: false
  include_stats: []
```

来源：

- `/sys/class/net/<iface>/speed`
- `/sys/class/net/<iface>/duplex`
- `/sys/class/net/<iface>/operstate`
- `/sys/class/net/<iface>/carrier`
- `/sys/class/net/<iface>/mtu`
- 可选 `ethtool -S <iface>`，但只采 `include_stats` 白名单

指标：

```text
node_ext_node_net_up{device="eth0"}
node_ext_node_net_carrier{device="eth0"}
node_ext_node_net_speed_bytes_per_second{device="eth0"}
node_ext_node_net_mtu_bytes{device="eth0"}
node_ext_node_net_info{device="eth0",driver="mlx5_core",duplex="full"}
node_ext_node_ethtool_stat{device="eth0",stat="rx_crc_errors"}
```

### netstat collector

配置：

```yaml
netstat:
  enabled: true
  interval: 30s
  timeout: 3s
  fields:
    - Tcp_RetransSegs
    - Tcp_InSegs
    - Tcp_OutSegs
    - Tcp_CurrEstab
    - Ip_InDiscards
    - Ip_OutDiscards
```

来源：

- `/proc/net/snmp`
- `/proc/net/netstat`

指标名格式：

```text
node_ext_node_netstat_tcp_retranssegs
node_ext_node_netstat_tcp_currestab
```

### textfile collector

配置：

```yaml
textfile:
  enabled: false
  interval: 60s
  timeout: 5s
  directories:
    - /var/lib/node_exporter/textfile_collector
  max_file_size_bytes: 1048576
  include_metrics: []
  exclude_metrics: []
```

说明：

- 读取目录下的 `*.prom`。
- 忽略 `# HELP`、`# TYPE` 等注释行。
- 支持普通 sample 行并合并到 exporter 输出。
- 同时输出每个文件的 mtime、size 和读取成功状态。
- `max_file_size_bytes`：单个 `.prom` 文件最大读取字节数，超出后只输出文件状态，`textfile_scrape_success=0`。
- `include_metrics`：指标名正则白名单，空列表表示不过滤。
- `exclude_metrics`：指标名正则黑名单，优先级高于白名单。
- 默认关闭，避免把不可控的 textfile 指标重新引入。

## filesystem collector

配置：

```yaml
filesystem:
  enabled: true
  interval: 30s
  timeout: 5s
  exclude_fstypes:
    - tmpfs
    - devtmpfs
    - proc
    - sysfs
    - cgroup
    - cgroup2
    - overlay
    - rpc_pipefs
  exclude_mountpoints:
    - "^/run"
    - "^/var/lib/docker"
    - "^/sys/fs/cgroup"
  expected_mountpoints:
    - /home
    - /opt
  health_check_mountpoints: []
  check_all_mounts_health: false
```

参数：

- `exclude_fstypes`：排除指定文件系统类型。
- `exclude_mountpoints`：排除指定挂载点，按正则匹配。
- `expected_mountpoints`：期望存在的关键挂载点。挂载消失时会明确输出 `present=0` 和 `healthy=0`。
- `health_check_mountpoints`：额外输出 `mount_healthy` 的挂载点列表。
- `check_all_mounts_health`：是否对所有采集到的挂载点输出 `mount_healthy`。默认 false，避免高基数和过多健康指标。

数据来源：

- `/proc/self/mounts`
- `statfs`

采集内容：

```text
node_ext_node_filesystem_mount_present{mountpoint="/home"}
node_ext_node_filesystem_mount_healthy{mountpoint="/home"}
node_ext_node_filesystem_size_bytes{device="in-fs",fstype="gpfs",mountpoint="/home"}
node_ext_node_filesystem_free_bytes{device="in-fs",fstype="gpfs",mountpoint="/home"}
node_ext_node_filesystem_avail_bytes{device="in-fs",fstype="gpfs",mountpoint="/home"}
node_ext_node_filesystem_usage_ratio{device="in-fs",fstype="gpfs",mountpoint="/home"}
node_ext_node_filesystem_files_total{device="in-fs",fstype="gpfs",mountpoint="/home"}
node_ext_node_filesystem_files_free{device="in-fs",fstype="gpfs",mountpoint="/home"}
node_ext_node_filesystem_readonly{device="in-fs",fstype="gpfs",mountpoint="/home"}
```

健康逻辑：

- `mount_present=1`：当前 mount 表里能看到该挂载点。
- `mount_present=0`：配置在 `expected_mountpoints` 中，但当前 mount 表里不存在。
- `mount_healthy=1`：该挂载点 `statfs` 成功。
- `mount_healthy=0`：挂载点缺失，或 `statfs` 失败。
- 默认只有 `expected_mountpoints` 和 `health_check_mountpoints` 会输出 `mount_healthy`；如果需要每个挂载点都输出，把 `check_all_mounts_health` 设为 true。

注意：

- `statfs` 受 collector `timeout` 控制，异常挂载不会无限卡住 exporter。
- 当前 GPFS 只按普通文件系统看容量和挂载健康；GPFS 自身健康、NSD、waiters、quorum 后续需要专门 collector。

## checks collector

配置：

```yaml
checks:
  enabled: false
  interval: 60s
  timeout: 5s
  files:
    - path: "/etc/passwd"
      sha256: false
    - path: "/etc/slurm/slurm.conf"
      sha256: true
```

参数：

- `files`：要检查的文件列表。
- `path`：文件路径。
- `sha256`：是否计算文件 SHA256。

采集内容：

```text
node_ext_check_file_exists{path="/etc/slurm/slurm.conf"}
node_ext_check_file_size_bytes{path="/etc/slurm/slurm.conf"}
node_ext_check_file_mtime_timestamp{path="/etc/slurm/slurm.conf"}
node_ext_check_file_changed{path="/etc/slurm/slurm.conf"}
```

变化检测逻辑：

- 首次采集 `changed=0`。
- 后续采集时，文件大小、mtime 或 SHA256 指纹变化，则 `changed=1`。
- `sha256=true` 会读取整个文件，更准确，但不建议用于大文件或频繁变化文件。

## services collector

配置：

```yaml
services:
  enabled: true
  interval: 60s
  timeout: 5s
  names:
    - gpfs.service
    - slurmd.service
    - munge.service
```

参数：

- `names`：要检查的 systemd unit 名称。

数据来源：

- `systemctl is-active <unit>`

采集内容：

```text
node_ext_service_up{service="slurmd",state="active"} 1
node_ext_service_info{service="slurmd",unit="slurmd.service"} 1
```

说明：

- `service_up=1` 表示 unit 当前是 `active`。
- `state` 保留 systemd 返回的原始状态，例如 `active`、`inactive`、`failed`、`unknown`。

## ib collector

配置：

```yaml
ib:
  enabled: true
  interval: 30s
  timeout: 5s
  prefer: "auto"
  sysfs_base_path: /sys/class/infiniband
  counter_path_templates:
    - "{base}/{hca}/ports/{port}/counters"
```

参数：

- `prefer`：IB 状态来源优先级，可选 `auto`、`sysfs`、`tools`、`net`。
- `sysfs_base_path`：IB sysfs 根路径，默认 `/sys/class/infiniband`。
- `counter_path_templates`：端口计数器目录模板，按顺序尝试。支持 `{base}`、`{hca}`、`{port}` 占位符，默认 `{base}/{hca}/ports/{port}/counters`。不同节点类型的路径不一致时，可以在这里添加额外模板。

采集来源：

- `sysfs`：读取 `/sys/class/infiniband`。
- `tools`：调用 `ibstat`。
- `net`：读取 `/sys/class/net`，识别 type 为 `32` 的 InfiniBand 网卡。
- `auto`：按 `sysfs -> tools -> net` 顺序尝试。

采集内容：

```text
node_ext_ib_port_up{hca="mlx5_0",port="1",netdev="ib0"} 1
node_ext_ib_port_info{hca="mlx5_0",port="1",netdev="ib0",state="ACTIVE",phys_state="LinkUp",rate="100 Gb/sec"} 1
node_ext_ib_port_state_id{hca="mlx5_0",port="1",netdev="ib0"} 4
node_ext_ib_port_physical_state_id{hca="mlx5_0",port="1",netdev="ib0"} 5
node_ext_ib_port_rcv_errors_total{hca="mlx5_0",port="1",netdev="ib0"} 0
node_ext_ib_port_link_down_total{hca="mlx5_0",port="1",netdev="ib0"} 0
node_ext_ib_port_symbol_error_total{hca="mlx5_0",port="1",netdev="ib0"} 0
node_ext_ib_port_rcv_bytes_total{hca="mlx5_0",port="1",netdev="ib0"} 123456
node_ext_ib_port_xmit_bytes_total{hca="mlx5_0",port="1",netdev="ib0"} 234567
node_ext_ib_port_rcv_bytes_per_second{hca="mlx5_0",port="1",netdev="ib0"} 1048576
node_ext_ib_port_xmit_bytes_per_second{hca="mlx5_0",port="1",netdev="ib0"} 2097152
node_ext_ib_source{source="sysfs"} 1
```

说明：

- `ib_port_up=1` 表示端口处于 ACTIVE/UP 状态。
- `ib_port_*_total` 来自 `counter_path_templates` 匹配到的 counter 目录，默认是 `/sys/class/infiniband/<hca>/ports/<port>/counters`，用于发现链路错误和端口抖动。
- `ib_port_rcv_bytes_total` 和 `ib_port_xmit_bytes_total` 来自 `port_rcv_data` / `port_xmit_data`，按 InfiniBand 4-byte word 计数换算为 bytes。`*_bytes_per_second` 由相邻两次采集的差值估算，首次采集不会输出速率。
- `ib_source` 表示本次采集使用的数据来源。

### 关于节点本机 IB counter 和物理链路线速

当前 `ib` collector 读取的是节点本机 HCA/sysfs 或本地工具暴露的端口计数器。该数据适合观察节点本机 IB/RDMA 活跃度、端口状态和错误，但不应在所有硬件批次上无条件等同于真实物理链路线速。

已验证现象：

- 在 cnode 批次，`/sys/class/infiniband/<hca>/ports/<port>/counters/port_rcv_data` 和 `port_xmit_data` 按 `delta * 4 / dt` 计算后，与 `ib_write_bw` 压测和交换机对端端口 counter 基本一致。
- 在 anode 批次，节点本机 `port_rcv_data` / `port_xmit_data`、以及 `ethtool -S <ib_netdev>` 中的 mlx5 RDMA vport byte counter 可能明显超过 100G 物理链路上限，并且交换机对端物理端口没有对应增长。因此这类本机 counter 在该批次上不能作为真实物理 IB 线速依据。
- Linux netdev counter（例如 `/sys/class/net/ibs6/statistics/rx_bytes`）只反映 IPoIB/netdev 层流量；MPI、GPFS 或 NCCL 等 RDMA verbs 流量可能不会完整体现在 netdev 统计中。

因此，监控中应区分两类口径：

- `node_ext_ib_port_*`：节点本机 HCA/sysfs 视角，表示本机 IB/RDMA counter 活跃度和端口状态。
- 交换机物理端口 counter：真实物理链路线速的推荐来源，尤其适用于本机 counter 已被验证异常的硬件批次。

推荐的真实物理 IB 速率采集方式是从交换机对端物理端口的 PMA counter 读取：

```text
PortXmitData
PortRcvData
PortXmitPkts
PortRcvPkts
```

方向关系：

```text
节点 RX = 交换机端口 PortXmitData
节点 TX = 交换机端口 PortRcvData
```

计算方式：

```text
node_rx_bytes_per_second = delta(switch_port_xmit_data) * 4 / dt
node_tx_bytes_per_second = delta(switch_port_rcv_data) * 4 / dt
node_rx_gbps = node_rx_bytes_per_second * 8 / 1e9
node_tx_gbps = node_tx_bytes_per_second * 8 / 1e9
```

示例映射：

```text
anode01 <-> switch lid 4 port 39
anode01 RX = switch lid 4 port 39 PortXmitData
anode01 TX = switch lid 4 port 39 PortRcvData

cnode01 <-> switch lid 1 port 51
cnode01 RX = switch lid 1 port 51 PortXmitData
cnode01 TX = switch lid 1 port 51 PortRcvData
```

`ib_switch_ports` 是集中式交换机端口 collector，运行在管理节点或少数采集节点上，而不是部署在每个计算节点。该 collector 按 `switch_lid` 分组批量查询端口，例如：

```bash
perfquery -x -C mlx5_0 -P 1 4 1-81
```

输出指标：

```text
cluster_ext_ib_switch_ports_mappings_loaded
cluster_ext_ib_switch_ports_mapping_error{reason}
cluster_ext_ib_switch_ports_query_duration_seconds{sw_lid}
cluster_ext_ib_switch_ports_query_error{sw_lid}
cluster_ext_ib_physical_link_speed_gbps{node="anode01",sw_lid="4",sw_port="39"}
cluster_ext_ib_physical_rx_bytes_per_second{node="anode01",sw_lid="4",sw_port="39"}
cluster_ext_ib_physical_tx_bytes_per_second{node="anode01",sw_lid="4",sw_port="39"}
cluster_ext_ib_physical_rx_packets_per_second{node="anode01",sw_lid="4",sw_port="39"}
cluster_ext_ib_physical_tx_packets_per_second{node="anode01",sw_lid="4",sw_port="39"}
cluster_ext_ib_physical_rate_valid{node="anode01",sw_lid="4",sw_port="39"}
cluster_ext_ib_physical_collect_error{node="anode01",sw_lid="4",sw_port="39"}
```

物理上限校验不应截断数值，而应输出 valid/error 状态。例如：

```text
if calculated_gbps > link_gbps * 1.05:
    ib_physical_rate_valid = 0
    ib_physical_collect_error = 1
else:
    ib_physical_rate_valid = 1
    ib_physical_collect_error = 0
```

### 交换机端口映射表和首次发现

集中式交换机端口 collector 需要一张 `node -> switch_lid/switch_port/link_gbps` 映射表。该映射不建议完全依赖运行时自动猜测，生产上应显式维护并定期校验。

配置形态：

```yaml
ib_switch_ports:
  enabled: true
  interval: 1m0s
  timeout: 2s
  command: perfquery
  local_hca: mlx5_0
  local_port: "1"
  mapping_file: /usr/local/etc/node-metrics-exporter/ib-switch-mapping.csv
  max_concurrency: 3
  valid_headroom_ratio: 1.05
  switches:
    - lid: "4"
      ports: 1-81
    - lid: "1"
      ports: 1-81
```

`switches` 可选。为空时，collector 会从映射表中的端口自动按 `switch_lid` 压缩为查询范围；如果某些交换机型号不支持逗号或范围语法，可以在 `switches` 中手工指定该交换机可用的端口表达式。

映射表是 CSV，第一行必须包含如下列：

```csv
node,switch_lid,switch_port,link_gbps
anode01,4,39,100
cnode01,1,51,100
```

这里可以只维护本机 counter 已确认异常、或者需要用交换机物理口径校准的节点。未写入映射表的节点不会输出 `cluster_ext_ib_physical_*` 指标，仍可继续使用节点侧 `node_ext_ib_port_*` 作为本机 HCA/sysfs 口径。

`--config-ui` 可以编辑 `ib_switch_ports` 的基础参数和 `switches`；CSV 映射表仍建议单独维护，便于从资产表、`ibnetdiscover`、`iblinkinfo` 或交换机侧导出结果批量生成。

首次维护建议流程：

1. 用 `ibnetdiscover`、`iblinkinfo`、交换机管理命令或现场资产表生成初始拓扑。
2. 导出 `node,switch_lid,switch_port,link_gbps` CSV。
3. 对每类节点抽样做闭环验证：节点本机 HCA、交换机端口、压测工具（如 `ib_write_bw`）三方在同一时间窗口对齐。
4. 将通过验证的映射表交给 collector 使用。
5. 后续在更换 HCA、线缆、交换机端口、节点名或 IB fabric 重配后更新映射表。

不同交换机型号、OFED/firmware 版本、`perfquery` 版本可能导致命令输出格式和支持的批量查询能力不同。实现 collector 前应先做一次 discovery：

- 全量列出每台交换机可查询的 LID 和端口范围。
- 对每台交换机执行一次端口范围查询，保存原始输出样本。
- 确认 `PortSelect`、`PortXmitData`、`PortRcvData`、`PortXmitPkts`、`PortRcvPkts` 字段格式稳定。
- 确认批量查询耗时、失败行为和超时设置。
- 对暂不支持批量查询的型号准备单端口 fallback，但应控制并发和周期。

生产建议：

- 采集周期：30s 或 60s；大规模场景优先 60s。
- 并发：按交换机分组，建议 3-5 并发起步。
- 超时：1-2s。
- 失败重试：最多 1 次。
- 不建议每个计算节点各自运行 `perfquery` 查询交换机端口。

验证命令：

```bash
./dist/cluster-metrics-exporter-linux-amd64 --config configs/cluster.yaml --diagnose --diagnose-collector ib_switch_ports --diagnose-command-output
curl -s http://127.0.0.1:9109/metrics/collectors/ib_switch_ports | grep -E 'cluster_ext_ib_switch_ports|cluster_ext_ib_physical_'
```

首次采集只会建立 counter 基线，不输出 `*_bytes_per_second` / `*_packets_per_second`；等待一个 `interval` 后第二次采集才会出现速率。

## edac collector

节点侧 collector，默认启用，低频读取内核 EDAC 计数。

配置：

```yaml
edac:
  enabled: true
  interval: 300s
  timeout: 5s
```

数据来源：

```text
/sys/devices/system/edac/mc/mc*
```

采集内容：

```text
node_ext_edac_memory_ce_count_total{mc="mc0",mc_name="Skylake Socket#0 IMC#0"}
node_ext_edac_memory_ce_noinfo_count_total{mc="mc0",mc_name="Skylake Socket#0 IMC#0"}
node_ext_edac_memory_ue_count_total{mc="mc0",mc_name="Skylake Socket#0 IMC#0"}
node_ext_edac_memory_controllers_found
```

## pcie_aer collector

节点侧 collector，默认启用，低频扫描 PCIe AER correctable error。

配置：

```yaml
pcie_aer:
  enabled: true
  interval: 300s
  timeout: 10s
  roots:
    - /sys/devices
  max_walk_depth: 12
```

采集内容：

```text
node_ext_pcie_aer_correctable_total{bdf="0000:3b:00.0"}
node_ext_pcie_aer_correctable_increase{bdf="0000:3b:00.0"}
node_ext_pcie_aer_correctable_delta{bdf="0000:3b:00.0"}
node_ext_pcie_aer_correctable_reset{bdf="0000:3b:00.0"}
node_ext_pcie_aer_devices_found
```

说明：

- `delta/increase/reset` 使用 exporter 内存缓存计算，进程重启后首次采集不会报增长。
- `max_walk_depth` 用于限制 `/sys/devices` 遍历范围，避免扫描过深。

## netdev_stats collector

节点侧可选 collector，默认关闭。它读取 `/sys/class/net/<iface>/statistics/*`，适合补充驱动侧错误计数。

配置：

```yaml
netdev_stats:
  enabled: false
  interval: 60s
  timeout: 5s
  exclude_interfaces:
    - "^lo$"
    - "^docker.*"
    - "^veth.*"
  include_stats:
    - rx_errors
    - tx_errors
    - rx_dropped
    - tx_dropped
```

采集内容：

```text
node_ext_netdev_stat_total{iface="eth0",stat="rx_errors",driver="mlx5_core",bdf="0000:3b:00.0"}
node_ext_netdev_stat_increase{iface="eth0",stat="rx_errors",driver="mlx5_core",bdf="0000:3b:00.0"}
node_ext_netdev_stat_delta{iface="eth0",stat="rx_errors",driver="mlx5_core",bdf="0000:3b:00.0"}
node_ext_netdev_stat_reset{iface="eth0",stat="rx_errors",driver="mlx5_core",bdf="0000:3b:00.0"}
node_ext_netdev_stats_interfaces_found
```

说明：

- 默认关闭是为了控制指标数量。
- `include_stats` 为空时会输出所有 sysfs statistics，不建议在大规模节点上直接开启。

## nvidia collector

配置：

```yaml
nvidia:
  enabled: true
  interval: 30s
  timeout: 10s
  command: "nvidia-smi"
  profile: "extended"
  collect_processes: true
  include_user_label: true
  uid_lookup_command: "getent"
  uid_cache_ttl: 8760h
```

参数：

- `command`：`nvidia-smi` 路径。默认从 `PATH` 查找。
- `profile`：GPU 查询档位，`basic` 或 `extended`。默认 `extended`，如果字段不兼容会自动回退到 `basic`。
- `collect_processes`：是否采集 `nvidia-smi --query-compute-apps`，用于进程级 GPU 显存和 Slurm job GPU 显存聚合。
- `include_user_label`：进程和 job GPU 指标是否带 `user` label。
- `uid_lookup_command`：进程 UID 到用户名的解析命令，默认 `getent`。为空时直接使用 UID 字符串，避免访问 NSS/LDAP。
- `uid_cache_ttl`：UID 解析缓存时间。UID/GID 一般近似静态，默认 8760h（约 1 年），减少 NSS/LDAP 查询。

执行命令：

```bash
nvidia-smi \
  --query-gpu=index,uuid,name,driver_version,persistence_mode,utilization.gpu,utilization.memory,memory.total,memory.used,temperature.gpu,power.draw,power.limit,clocks.sm,clocks.mem,clocks.gr,pcie.link.gen.current,pcie.link.width.current,fan.speed \
  --format=csv,noheader,nounits

nvidia-smi \
  --query-compute-apps=pid,gpu_uuid,process_name,used_memory \
  --format=csv,noheader,nounits
```

采集内容：

```text
node_ext_gpu_info{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_utilization_ratio{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_memory_utilization_ratio{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_memory_total_bytes{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_memory_used_bytes{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_memory_free_bytes{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_temperature_celsius{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_power_watts{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_power_limit_watts{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_clock_sm_mhz{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_clock_memory_mhz{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_clock_graphics_mhz{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_pcie_link_gen_current{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_pcie_link_width_current{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_fan_speed_ratio{index="0",uuid="GPU-xxx",name="Tesla V100-PCIE-32GB"}
node_ext_gpu_process_memory_used_bytes{pid="1234",uuid="GPU-xxx",process="python",job_id="12345",user="alice"}
node_ext_slurm_job_gpu_allocation_info{job_id="12345",pid="1234",uuid="GPU-xxx",process="python",user="alice",cuda_visible_devices="0",slurm_step_gpus="0",slurm_job_gpus="0"}
node_ext_slurm_job_gpu_memory_used_bytes{job_id="12345",uuid="GPU-xxx",user="alice"}
node_ext_slurm_job_gpu_processes{job_id="12345",uuid="GPU-xxx",user="alice"}
```

说明：

- GPU 利用率和风扇转速输出为 ratio，例如 `80%` 输出 `0.8`。
- 显存从 MiB 转为 bytes。
- 进程级 GPU 显存来自 `--query-compute-apps`。
- 如果进程环境变量里存在 `SLURM_JOB_ID` 或 `SLURM_JOBID`，会聚合出 Slurm job 级 GPU 显存。
- 如果进程环境变量里存在 `CUDA_VISIBLE_DEVICES`、`SLURM_STEP_GPUS` 或 `SLURM_JOB_GPUS`，会输出 `slurm_job_gpu_allocation_info`，用于把 Slurm 分配视角和 `nvidia-smi` 实际使用的 GPU UUID 关联起来。
- 这不是完整 DCGM API 实现，但覆盖了 DCGM exporter 中常用的基础 GPU 运行状态、功率、时钟、PCIe 和进程显存指标。
- `basic` 档只查基础状态、利用率、显存、温度、功率和风扇；`extended` 额外查 power limit、时钟和 PCIe 链路。
- ECC、XID、NVLink、MIG、profiling 指标后续需要 DCGM/hostengine 模式或额外命令支持。
- 没有 `nvidia-smi` 时只会导致该 collector `up=0`。

## oom collector

节点侧 collector，默认关闭。用于从内核日志里统计最近窗口内的 OOM 事件。

配置：

```yaml
oom:
  enabled: false
  interval: 300s
  timeout: 10s
  sources:
    - journal
    - dmesg
  journal_command: "journalctl"
  dmesg_command: "dmesg"
  since: "10m"
  include_messages: false
  max_messages: 20
```

参数：

- `sources`：按顺序尝试日志来源，支持 `journal` 和 `dmesg`。
- `since`：`journalctl --since` 的时间窗口，例如 `10m`。
- `include_messages`：是否输出 OOM 事件 info 指标，默认关闭，避免高基数。
- `max_messages`：开启 `include_messages` 后最多输出多少条事件。

采集内容：

```text
node_ext_oom_events_window{source="journal"}
node_ext_oom_kill_events_window{source="journal"}
node_ext_oom_cgroup_events_window{source="journal"}
node_ext_oom_last_event_timestamp{source="journal"}
node_ext_oom_source_up{source="journal"}
```

说明：

- 这些指标是“窗口内数量”，不是严格单调递增 counter。
- `journalctl` 或 `dmesg` 可能受权限限制，所以默认关闭；需要时在节点上确认命令权限后再开启。
- Slurm 作业级 OOM 已由 cluster 侧 `slurm_acct` 负责。

## accelerator_custom

配置：

```yaml
accelerator_custom:
  enabled: false
  interval: 30s
  timeout: 5s
  command: ""
  parser: "reserved"
  labels: {}
```

说明：

- 这是非 NVIDIA 加速卡预留项。
- 当前还没有实际 parser。
- 后续拿到具体设备命令和输出格式后再实现。

## ipmi collector

配置：

```yaml
ipmi:
  enabled: true
  interval: 600s
  timeout: 30s
  command: "ipmitool"
  mode: "sensor list"
  include_sensors:
    - ".*Temp.*"
    - ".*Fan.*"
    - ".*Power.*"
    - ".*Volt.*"
  exclude_sensors: []
```

参数：

- `command`：`ipmitool` 路径。
- `mode`：传给 `ipmitool` 的参数字符串，默认 `sensor list`，会拆成 `ipmitool sensor list` 执行。
- `include_sensors`：sensor 名称正则白名单，空列表表示不过滤。默认只保留温度、风扇、功率、电压类 sensor。
- `exclude_sensors`：sensor 名称正则黑名单，优先级高于白名单。
- 默认采集间隔为 600s，因为 BMC/IPMI 查询通常比 procfs/sysfs 慢且更重。常驻服务模式下 Prometheus 只读取 exporter 内存里的上次采集结果，不会在 HTTP 请求路径上直接执行 `ipmitool`。

默认执行：

```bash
ipmitool sensor list
```

采集内容：

```text
node_ext_ipmi_temperature_celsius{name="Inlet Temp",unit="degrees C"}
node_ext_ipmi_voltage_volts{name="CPU1 VCore",unit="Volts"}
node_ext_ipmi_fan_speed_rpm{name="FAN1 F Speed",unit="RPM"}
node_ext_ipmi_power_watts{name="Power",unit="Watts"}
node_ext_ipmi_sensor_value{name="CPU1 DTS",unit="unspecified"}
```

分类逻辑：

- unit/name 包含 `degrees C` 或 `temp`，归类为温度。
- unit/name 包含 `Volts`，归类为电压。
- unit/name 包含 `RPM` 或 `fan`，归类为风扇。
- unit/name 包含 `Watts` 或 `power`，归类为功率。
- 其他数值型 sensor 输出为 `ipmi_sensor_value`。

## slurm collector

配置：

```yaml
slurm:
  enabled: true
  interval: 30s
  timeout: 10s
  scontrol: "scontrol"
  squeue: "squeue"
  node_name: ""
  scheduler_enabled: false
  scheduler_refresh_interval: 300s
  collect_processes: true
  include_user_label: true
  process_discovery:
    methods:
      - cgroup
      - environ
  cgroup:
    enabled: true
    roots:
      - /sys/fs/cgroup/system.slice/slurmstepd.scope
      - /sys/fs/cgroup/slurm
      - /sys/fs/cgroup
    max_walk_depth: 10
    job_dir_patterns:
      - "job_([0-9]+)"
      - "job([0-9]+)"
      - "slurmstepd.*job_([0-9]+)"
    proc_file_patterns:
      - "step_*/user/task_*/cgroup.procs"
      - "step_*/cgroup.procs"
      - "cgroup.procs"
      - "tasks"
    memory_current_files:
      - memory.current
      - memory.usage_in_bytes
  user_resolve:
    enabled: true
    refresh_interval: 300s
    job_user_cache_ttl: 1h
    uid_cache_ttl: 8760h
    uid_negative_cache_ttl: 5m
    uid_lookup_command: "getent"
```

参数：

- `scontrol`：`scontrol` 命令路径。
- `squeue`：`squeue` 命令路径。
- `node_name`：Slurm 节点名。为空时使用系统 hostname。
- `scheduler_enabled`：是否在节点侧访问 Slurm 管理端。默认 `false`，只从本机 cgroup 和 `/proc` 采集作业事实，避免每个计算节点执行 `squeue/scontrol`。
- `scheduler_refresh_interval`：`scheduler_enabled: true` 时访问 Slurm 管理端的最小间隔。`scontrol show node` 和 `squeue -w <node>` 结果会在 exporter 内存里缓存，默认 300s。
- `collect_processes`：是否采集本节点 Slurm 作业进程级指标。
- `include_user_label`：是否在 Slurm job/process 指标里带 `user` label。这里的 user 来自 Slurm 或 UID 解析，不是 users collector 的登录状态判断。
- `process_discovery.methods`：作业进程发现顺序。默认先 `cgroup`，无结果再回退 `environ`。
- `cgroup.enabled`：是否启用 Slurm cgroup 进程发现。
- `scheduler_enabled: false` 时，进程级指标默认展开本机 Slurm cgroup 中仍有进程的 job；`scheduler_enabled: true` 时，只展开 `squeue -w <node> -t RUNNING` 仍认为运行中的 job。cgroup 里残留但 Slurm 不再认为运行的 job 会输出 stale 指标。
- `cgroup.roots`：Slurm cgroup 搜索根路径，不同集群可以按实际路径调整。
- `cgroup.max_walk_depth`：每个 root 的最大递归深度，默认 10，防止兜底 root 扫描过深。
- `cgroup.job_dir_patterns`：从 cgroup 路径中提取 job id 的正则，取第一个捕获组。
- `cgroup.proc_file_patterns`：相对 job cgroup 目录的进程文件 glob，支持 `cgroup.procs` 和 cgroup v1 `tasks`。
- `cgroup.memory_current_files`：相对 job cgroup 目录的当前内存文件名，用于输出 job cgroup 当前内存。
- `user_resolve.enabled`：是否启用作业用户解析和缓存。
- `user_resolve.refresh_interval`：兼容旧配置；未显式设置 `scheduler_refresh_interval` 时会作为 Slurm 调度端查询缓存周期。
- `user_resolve.job_user_cache_ttl`：`job_id -> user` 缓存有效期。默认 1h。
- `user_resolve.uid_cache_ttl`：`uid -> user` 成功解析缓存有效期。默认 8760h（约 1 年）。
- `user_resolve.uid_negative_cache_ttl`：UID 解析失败时的短缓存有效期。默认 5m。
- `user_resolve.uid_lookup_command`：UID 兜底解析命令，默认 `getent`。为空时不查 NSS/LDAP，直接使用 UID 字符串。

本地作业信息来源：

- 优先使用 Slurm cgroup 的 `cgroup.procs/tasks`，并保留文件中的 PID 顺序。
- 对每个 job，优先读取前两个 PID 的 `/proc/<pid>/cmdline` 和 `/proc/<pid>/environ`。第一个 PID 通常对应 batch shell/script，第二个 PID 通常对应用户实际执行程序；第二个 PID 的完整 cmdline 会通过 `slurm_job_local_info` 的 `second_cmdline` label 输出。
- 如果前两个 PID 完全没有可用信息，再回退到全 PID 扫描，并用 `SLURM_TASK_PID` 辅助定位 batch/script 入口。
- 本地信息会尽量提取 `SLURM_JOB_USER`、`SLURM_JOB_NAME`、`SLURM_JOB_PARTITION`、`SLURM_JOB_QOS`、`SLURM_SUBMIT_DIR`、`SLURM_SUBMIT_HOST`、`SLURM_NTASKS`、`SLURM_CPUS_ON_NODE`、`SLURM_JOB_NODELIST` 等环境变量。

调度端节点状态来源（仅 `scheduler_enabled: true`）：

```bash
scontrol show node <node>
```

运行作业数来源：

```bash
squeue -h -w <node> -t RUNNING -o %i
```

作业用户批量刷新来源：

```bash
squeue -h -w <node> -t RUNNING -o "%i|%u"
```

以上 Slurm 管理端查询会按 `scheduler_refresh_interval` 复用缓存；collector 自身仍可 30s 更新本地 cgroup/proc 进程数据。

用户解析优先级：

1. 内存里的 `job_id -> user` 缓存。
2. 本机 `/proc/<pid>/environ` 中的 `SLURM_JOB_USER`、`USER`、`LOGNAME`。
3. `scheduler_enabled: true` 时，通过按节点过滤的 `squeue` 同步当前 running job 用户映射。
4. 如果仍没有用户，则从进程 `/proc/<pid>/status` 取 UID。
5. UID 通过 `getent passwd <uid>` 解析用户名，并按 `uid_cache_ttl` 缓存。
6. 如果解析失败，按 `uid_negative_cache_ttl` 缓存 UID 字符串，避免频繁打 NSS/LDAP。

作业进程发现逻辑：

1. `cgroup`：在配置的 `cgroup.roots` 下查找匹配 `job_dir_patterns` 的目录，从 `proc_file_patterns` 读取 PID。这通常比全量扫描 `/proc/<pid>/environ` 更轻。
2. `environ`：遍历 `/proc/<pid>/environ` 查找 `SLURM_JOB_ID` 或 `SLURM_JOBID`，作为兼容性回退。
3. 找到 PID 后再读取 `/proc/<pid>/stat`、`/proc/<pid>/io`、`/proc/<pid>/comm` 和 `/proc/<pid>/status`。

节点级指标：

```text
node_ext_slurm_node_info{node="gnode01"}
node_ext_slurm_node_state{node="gnode01",state="idle"}
node_ext_slurm_node_cpus_total{node="gnode01"}
node_ext_slurm_node_cpus_allocated{node="gnode01"}
node_ext_slurm_node_memory_total_megabytes{node="gnode01"}
node_ext_slurm_node_memory_allocated_megabytes{node="gnode01"}
node_ext_slurm_node_gres_info{node="gnode01",gres="gpu:v100:2"}
node_ext_slurm_node_jobs_running{node="gnode01"}
```

进程级指标来源：

- Slurm cgroup `cgroup.procs` 或 `tasks`
- Slurm cgroup `memory.current` 或 `memory.usage_in_bytes`
- `/proc/<pid>/environ`
- `/proc/<pid>/stat`
- `/proc/<pid>/io`
- `/proc/<pid>/comm`

识别逻辑：

- 优先按 `process_discovery.methods` 从 cgroup 路径发现作业 PID。
- cgroup 无结果时，回退遍历 `/proc/<pid>` 并从环境变量查找 `SLURM_JOB_ID` 或 `SLURM_JOBID`。
- 找到后认为该进程属于对应 Slurm job。
- 数组任务会额外从 `/proc/<pid>/environ` 读取 `SLURM_ARRAY_JOB_ID` 和 `SLURM_ARRAY_TASK_ID`。节点侧 `job_id` 保留真实运行 JobId，`array_display_id` 输出 Slurm 展示 ID，例如 `150154_5`。

进程级指标：

```text
node_ext_slurm_job_process_info{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice",pid="1234",command="python"}
node_ext_slurm_job_process_cpu_seconds_total{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice",pid="1234",command="python"}
node_ext_slurm_job_process_cpu_usage_ratio{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice",pid="1234",command="python"}
node_ext_slurm_job_process_memory_rss_bytes{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice",pid="1234",command="python"}
node_ext_slurm_job_process_read_bytes_total{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice",pid="1234",command="python"}
node_ext_slurm_job_process_write_bytes_total{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice",pid="1234",command="python"}
node_ext_slurm_job_process_discovery_jobs{method="cgroup"}
node_ext_slurm_job_process_network_metrics_supported{method="procfs"}
node_ext_slurm_job_stale_cgroups{method="cgroup"}
node_ext_slurm_job_stale_cgroups_with_processes{method="cgroup"}
node_ext_slurm_job_stale_empty_cgroups{method="cgroup"}
node_ext_slurm_job_stale_info{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="unknown"}
node_ext_slurm_job_stale_processes{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="unknown"}
node_ext_slurm_job_stale_cgroup_memory_current_bytes{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="unknown"}
```

job 级聚合指标：

```text
node_ext_slurm_job_processes{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice"}
node_ext_slurm_job_cgroup_memory_current_bytes{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice"}
node_ext_slurm_job_cpu_seconds_total{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice"}
node_ext_slurm_job_memory_rss_bytes{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice"}
node_ext_slurm_job_read_bytes_total{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice"}
node_ext_slurm_job_write_bytes_total{job_id="12345",array_job_id="",array_task_id="",array_display_id="",user="alice"}
```

说明：

- CPU total 来自进程累计 CPU 时间。
- CPU usage ratio 需要至少两次采集后才会出现。
- RSS 来自 `/proc/<pid>/stat`。
- IO 来自 `/proc/<pid>/io` 的 `read_bytes` 和 `write_bytes`。
- 作业用户解析有缓存，避免每个采集周期频繁请求 Slurm、NSS 或 LDAP。

### 关于 Slurm cgroup 和进程级网络带宽

Slurm 通常会使用 cgroup 管理 job 或 step 的 CPU、内存、设备等资源，但这不等于 Linux cgroup 自动提供“每个进程或每个 job 的网络收发字节数”。

当前版本不能直接输出作业进程级网络带宽，原因是：

- `/proc/<pid>/net/dev` 在常见配置下看到的是进程所在 network namespace 的网卡计数，不是该进程自己的网络计数。
- cgroup v1/v2 的 CPU、memory、io 有较明确的统计接口，但网络流量不是通用 cgroup 核心控制器提供的 per-cgroup byte counter。
- Slurm 的 cgroup 插件能限制/归组资源，但通常不会直接暴露 job 网络字节计数。

后续可选方案：

- eBPF：按 cgroup id、pid、socket 或 task 统计收发字节，准确性最好，但需要内核能力和权限。
- nftables/iptables owner 或 cgroup match：可做部分统计，但规则复杂，且对高性能网络、RDMA、容器场景有局限。
- Slurm cgroup 路径聚合：当前已支持模板化定位 job cgroup，并读取 `cgroup.procs/tasks` 和当前内存；网络仍需要额外机制。
- 采网卡级带宽 + 作业进程资源：当前版本已经能给节点网卡级网络和作业进程 CPU/内存/IO，网络归因后续单独做。

因此 README 中的 `node_ext_slurm_job_process_network_metrics_supported{method="procfs"} 0` 是明确告诉使用方：当前 procfs 方案不支持进程级网络带宽。

## slurm_program collector

节点侧 collector，默认启用。它把本节点 Slurm 作业进程识别为低基数的真实应用程序，例如 `vasp`、`gaussian`、`qe`、`gromacs`、`python`，避免 Grafana 里只看到 `bash`、`mpirun`、`slurmstepd`。

配置：

```yaml
slurm_program:
  enabled: true
  interval: 60s
  timeout: 10s
  include_user_label: true
  include_job_info: true
  include_process_info: false
  max_processes_per_job: 20
  squeue: "squeue"
  scontrol: "scontrol"
  node_name: ""
  scheduler_enabled: false
  scontrol_fallback: true
  scontrol_cache_ttl: 24h
  scontrol_retry_ttl: 1m
  fallback_uid_min: 0
  fallback_uid_max: 0
  exclude_users: []
  exclude_uids: []
  states:
    - RUNNING
    - COMPLETING
  cgroup:
    enabled: true
    roots:
      - /sys/fs/cgroup/system.slice/slurmstepd.scope
      - /sys/fs/cgroup/slurm
      - /sys/fs/cgroup
    max_walk_depth: 10
    job_dir_patterns:
      - "job_([0-9]+)"
      - "job([0-9]+)"
      - "slurmstepd.*job_([0-9]+)"
    proc_file_patterns:
      - "step_*/user/task_*/cgroup.procs"
      - "step_*/cgroup.procs"
      - "cgroup.procs"
      - "tasks"
  rules:
    ignore_bases:
      - bash
      - slurmstepd
      - srun
      - mpirun
    exact:
      vasp_std: vasp
      g16: gaussian
      pw.x: qe
      python3: python
    regex:
      - pattern: "^vasp($|[._-].*)"
        program: "vasp"
```

默认 `scheduler_enabled: false`，不执行 `squeue/scontrol`，本机 cgroup 中仍有进程的 job 会被视为 running。若显式启用调度端查询，`squeue` 会按本节点过滤：

```bash
squeue -h -w <node> -t RUNNING,COMPLETING -o "%i<US>%u<US>%T"
```

其中 `<US>` 是 ASCII Unit Separator 控制字符。代码侧不用可见的 `|` 作为字段分隔，避免用户 job name 等字段里包含 `|` 时把行解析错位；作业名会作为 `job_name` 标签保留。

`scheduler_enabled: false` 时，collector 仍会从本机 Slurm cgroup、进程环境和 `/proc` 信息识别 Job ID，并继续输出本地能够确定的程序、进程数和 Job 指标；不会执行 `squeue`、`scontrol`，也不会因为缺少调度端的用户名、JobName、NodeList 等增强字段而失败。此模式下用户优先使用本机进程 UID 解析结果，缺失的 JobName 等字段使用 `unknown`，Job 状态表示本机仍观察到进程，不代表调度端状态。

只有在 cgroup 没有发现 Job/PID 时才会进入 `/proc` fallback。fallback 首先通过 `/proc/<pid>` 目录 owner UID 过滤进程，再读取候选 PID 的 status、environ、cmdline 等信息；不会对 root、Slurm/munge/nobody 等系统账号读取完整进程环境。`fallback_uid_min` 和 `fallback_uid_max` 为 0 时读取 `/etc/login.defs` 的 `UID_MIN`/`UID_MAX`，`exclude_users` 和 `exclude_uids` 可用于补充现场账号排除规则。普通用户判断基于 UID 范围，不要求该用户存在于本机 `/etc/passwd`，以兼容 LDAP/NSS。

这样即使启用调度端查询，也不会在每个计算节点上拉取全局 running job 列表。全局队列和全局作业统计应放在服务端 `cluster-metrics-exporter` 的 `slurm_global` / `slurm_acct`。

识别逻辑：

- 优先从 Slurm cgroup 的 `cgroup.procs/tasks` 定位 job -> pid。
- 保留 `cgroup.procs/tasks` 文件中的 PID 顺序；第一个 PID 通常是 batch shell/script，第二个 PID 通常是用户实际执行程序。
- cgroup 无结果时，回退扫描 `/proc/<pid>/environ` 中的 `SLURM_JOB_ID`。
- 对每个 PID 读取 `/proc/<pid>/exe`、`cmdline`、`comm`。
- 跳过 `ignore_bases` 中的包装进程，并检查 `cmdline` 里的所有参数，识别 `mpirun vasp_std`、`python xxx.py` 这类多层启动。
- 无论程序分类结果如何，第二个 PID 的完整原始 cmdline 都会通过 `slurm_program_job_command_info` 的 `second_cmdline` label 输出。
- 先按 `rules.exact` 精确映射，再按 `rules.regex` 正则映射；同一个 job 会选择得分最高的真实程序，而不是随机取第一个 PID。
- 如果仍识别为 `other`，且 `scheduler_enabled` 与 `scontrol_fallback` 都开启，会对该 job 执行一次 `scontrol -o show job <job_id>`，从 `Command/WorkDir/JobName/StdOut/StdErr` 辅助识别并缓存；scheduler disabled 时该 fallback 始终关闭。
- 解释器类作业默认归为 `python/r/java/matlab`，不把脚本名放入 `program` 标签。

采集内容：

```text
node_ext_slurm_program_jobs{program="vasp",user="alice",state="running"}
node_ext_slurm_program_processes{program="vasp",user="alice",state="running"}
node_ext_slurm_program_job_info{job_id="12345",program="vasp",user="alice",state="running"}
node_ext_slurm_program_job_processes{job_id="12345",program="vasp",user="alice",state="running"}
node_ext_slurm_program_job_command_info{job_id="12345",second_cmdline="mpirun ./zhouxh"}
node_ext_slurm_program_jobs_discovered
node_ext_slurm_program_jobs_running_discovered
node_ext_slurm_program_detect_source_jobs{source="process:exact"}
node_ext_slurm_program_scontrol_fallbacks
node_ext_slurm_program_stale_jobs
node_ext_slurm_program_stale_jobs_with_processes
```

可选高基数指标：

```text
node_ext_slurm_program_process_info{job_id="12345",pid="2345",program="vasp",command="vasp_std"}
```

说明：

- `include_process_info` 默认关闭，避免 pid/command 标签带来高基数。
- `rules.exact`、`rules.regex`、`rules.ignore_bases` 都可以在 YAML 或 `--config-ui` 中扩展，适配本集群软件栈。
- `scontrol_fallback` 只在进程侧无法识别真实程序时触发，并按 `scontrol_cache_ttl` 缓存；失败按 `scontrol_retry_ttl` 重试，避免每轮重复访问 Slurm。
- 当前版本不读取提交脚本内容，避免在共享文件系统上放大 IO；如果脚本名或路径包含程序名，可以通过 `rules.regex` 匹配 `Command/WorkDir`。
- 残留任务进程可用它和 cluster 侧 Slurm 状态组合判断：

```promql
node_ext_slurm_program_job_processes > 0
unless on(job_id)
cluster_ext_slurm_job_state{state="running"} == 1
```

## slurm_global collector

该 collector 由 `cluster-metrics-exporter` 使用，默认在 `configs/cluster.yaml` 中启用；节点侧配置中默认关闭。

配置：

```yaml
slurm_global:
  enabled: true
  interval: 60s
  timeout: 15s
  scontrol: "scontrol"
  squeue: "squeue"
  include_jobs: true
  include_nodes: true
  include_job_nodes: true
  job_node_cache_ttl: 24h
  job_node_failed_retry_ttl: 1m
  job_node_retain_ttl: 10m
  include_job_detail_paths: false
  job_detail_cache_ttl: 720h
  job_detail_failed_retry_ttl: 5m
  job_detail_cache_path: /var/lib/cluster-metrics-exporter/slurm_job_detail_cache.json
  job_detail_path_labels:
    - command
    - workdir
    - stdout
    - stderr
  states:
    - RUNNING
    - PENDING
    - COMPLETING
    - CONFIGURING
```

参数：

- `squeue`：全局 job 状态来源。
- `scontrol`：全局 node 状态来源。
- `include_jobs`：是否采集全局 job 列表。
- `include_nodes`：是否采集 Slurm node 状态。
- `include_job_nodes`：是否采集 running/completing job 的节点级分配详情。启用后，collector 会先用 `squeue` 发现当前运行作业，然后对首次出现或缓存过期的作业执行一次 `scontrol show job -d <job_id>`。
- `job_node_cache_ttl`：成功解析后的 job-node 分配缓存时间，默认 `24h`。通常作业开始运行后的节点分配不会变化，所以不需要每轮重复查询。
- `job_node_failed_retry_ttl`：某个 job-node 分配详情查询失败后的重试间隔，默认 `1m`。
- `job_node_retain_ttl`：作业从 `squeue` 消失后，已缓存指标继续保留的时间，默认 `10m`，用于避免 Prometheus 短暂空洞。
- `include_job_detail_paths`：是否输出 job 的提交脚本、工作目录、stdout/stderr 路径。默认关闭，避免路径 label 增加基数或暴露敏感目录。
- `job_detail_cache_ttl`：成功解析 job detail 后的缓存时间，默认 `720h`（30 天）。同一个 job_id 通常只查询一次。
- `job_detail_failed_retry_ttl`：job detail 查询失败后的重试间隔，默认 `5m`。
- `job_detail_cache_path`：job detail 缓存落盘路径。老配置缺少该字段时会自动使用默认路径；设置为 `"-"` 可禁用落盘。
- `job_detail_path_labels`：允许输出到 `cluster_ext_slurm_job_detail_info` 的路径标签，可选 `command/workdir/stdout/stderr`。
- `states`：要从 `squeue` 查询的 job 状态列表，默认只查常用活动状态，避免把历史完成作业拉进 exporter。

执行命令：

```bash
squeue -h -t RUNNING,PENDING,COMPLETING,CONFIGURING -o "%i<US>%F<US>%K<US>%j<US>%u<US>%T<US>%P<US>%D<US>%C<US>%m<US>%b<US>%M<US>%l<US>%S<US>%R<US>%V<US>%L"
squeue -h -t RUNNING,COMPLETING -o "%i<US>%F<US>%K<US>%j<US>%u<US>%T<US>%P"
scontrol show job -d <job_id>
scontrol show nodes
```

其中 `<US>` 是 ASCII Unit Separator 控制字符。扩展字段中，`%F` 是 ArrayJobId，`%K` 是 ArrayTaskId，`%M` 是已运行时间，`%l` 是 time limit，`%S` 是开始时间，`%V` 是提交时间，`%L` 是剩余时间。collector 会先尝试带数组字段的扩展格式；如果现场 Slurm 版本不支持新增字段导致 `squeue` 失败，会自动回退到旧格式并继续采集基础 job/node 指标。首次成功后会在 exporter 进程内缓存可用格式，后续采集不会重复探测。collector 会严格校验字段数和 Slurm 状态，解析失败的行会跳过并计入 `cluster_ext_slurm_job_parse_bad_rows_total`，避免异常 job name 污染 `state/user/partition` 标签。

采集内容：

```text
cluster_ext_slurm_job_info{job_id="12345",array_job_id="",array_task_id="",job_name="train",user="alice",state="running",partition="gpu",reason="node01"}
cluster_ext_slurm_job_info{job_id="153809_1",array_job_id="153809",array_task_id="1",job_name="array-task",user="alice",state="running",partition="cpu",reason="node01"}
cluster_ext_slurm_job_state{job_id="12345",array_job_id="",array_task_id="",job_name="train",user="alice",state="running",partition="gpu"}
cluster_ext_slurm_job_nodes_requested{job_id="12345",array_job_id="",array_task_id="",job_name="train",user="alice",state="running",partition="gpu"}
cluster_ext_slurm_job_cpus_requested{job_id="12345",array_job_id="",array_task_id="",job_name="train",user="alice",state="running",partition="gpu"}
cluster_ext_slurm_job_memory_requested_megabytes{job_id="12345",job_name="train",user="alice",state="running",partition="gpu"}
cluster_ext_slurm_job_gres_info{job_id="12345",job_name="train",user="alice",state="running",partition="gpu",gres="gpu:1"}
cluster_ext_slurm_job_gpus_requested{job_id="12345",job_name="train",user="alice",state="running",partition="gpu"}
cluster_ext_slurm_job_submit_timestamp_seconds{job_id="12345",job_name="train",user="alice",state="running",partition="gpu"}
cluster_ext_slurm_job_start_timestamp_seconds{job_id="12345",job_name="train",user="alice",state="running",partition="gpu"}
cluster_ext_slurm_job_elapsed_seconds{job_id="12345",job_name="train",user="alice",state="running",partition="gpu"}
cluster_ext_slurm_job_time_limit_seconds{job_id="12345",job_name="train",user="alice",state="running",partition="gpu"}
cluster_ext_slurm_job_time_left_seconds{job_id="12345",job_name="train",user="alice",state="running",partition="gpu"}
cluster_ext_slurm_job_queue_duration_seconds{job_id="12345",job_name="train",user="alice",state="pending",partition="gpu"}
cluster_ext_slurm_job_node_info{job_id="12345",array_job_id="",array_task_id="",job_name="train",user="alice",account="alice",state="running",partition="gpu",node="gnode01"}
cluster_ext_slurm_job_node_cpus_allocated{job_id="12345",array_job_id="",array_task_id="",job_name="train",user="alice",account="alice",state="running",partition="gpu",node="gnode01"}
cluster_ext_slurm_job_node_memory_allocated_bytes{job_id="12345",job_name="train",user="alice",account="alice",state="running",partition="gpu",node="gnode01"}
cluster_ext_slurm_job_node_gres_info{job_id="12345",job_name="train",user="alice",account="alice",state="running",partition="gpu",node="gnode01",gres="gpu:4"}
cluster_ext_slurm_job_node_allocation_estimated{job_id="12345",job_name="train",user="alice",account="alice",state="running",partition="gpu",node="gnode01"}
cluster_ext_slurm_job_node_jobs_discovered
cluster_ext_slurm_job_node_cache_entries
cluster_ext_slurm_job_node_cache_hits
cluster_ext_slurm_job_node_query_failures
cluster_ext_slurm_job_detail_info{job_id="12345",array_job_id="",array_task_id="",job_name="train",user="alice",account="alice",state="running",partition="gpu",command="/home/alice/run.sh",workdir="/home/alice/case1",stdout="/home/alice/slurm-12345.out",stderr="/home/alice/slurm-12345.err"}
cluster_ext_slurm_job_detail_jobs_discovered
cluster_ext_slurm_job_detail_cache_entries
cluster_ext_slurm_job_detail_cache_hits
cluster_ext_slurm_job_detail_query_failures
cluster_ext_slurm_job_parse_bad_rows_total
cluster_ext_slurm_jobs{state="running",partition="gpu"}
cluster_ext_slurm_node_info{node="gnode01",state="allocated"}
cluster_ext_slurm_node_state{node="gnode01",state="allocated"}
cluster_ext_slurm_node_state_flag{node="gnode01",flag="drain"}
cluster_ext_slurm_node_cpus_total{node="gnode01"}
cluster_ext_slurm_node_cpus_allocated{node="gnode01"}
cluster_ext_slurm_node_memory_total_megabytes{node="gnode01"}
cluster_ext_slurm_node_memory_allocated_megabytes{node="gnode01"}
cluster_ext_slurm_node_gres_info{node="gnode01",gres="gpu:v100:2"}
cluster_ext_slurm_node_gpus_total{node="gnode01"}
cluster_ext_slurm_node_gpus_allocated{node="gnode01"}
```

新增 job-node 指标说明：

| 指标 | 作用 |
| --- | --- |
| `cluster_ext_slurm_job_node_info` | 标记 job 分配到了哪个节点，值固定为 1。 |
| `cluster_ext_slurm_job_node_cpus_allocated` | job 在该节点分配的 CPU core 数。 |
| `cluster_ext_slurm_job_node_memory_allocated_bytes` | job 在该节点分配的内存，单位 bytes。 |
| `cluster_ext_slurm_job_node_gres_info` | job 在该节点的 GRES 信息，例如 `gpu:4`。 |
| `cluster_ext_slurm_job_node_allocation_estimated` | 值为 1 表示节点级分配由 `NodeList/NumCPUs` 估算得出。 |
| `cluster_ext_slurm_job_node_jobs_discovered` | 本轮从 `squeue` 发现的 running/completing job 数。 |
| `cluster_ext_slurm_job_node_cache_entries` | exporter 当前 job-node 缓存条目数。 |
| `cluster_ext_slurm_job_node_cache_hits` | 本轮命中缓存的 job 数，命中后不重复查 `scontrol`。 |
| `cluster_ext_slurm_job_node_query_failures` | 本轮 `scontrol show job -d` 查询或解析失败的 job 数。 |
| `cluster_ext_slurm_job_detail_info` | 可选输出 job 的 `Command/WorkDir/StdOut/StdErr`，值固定为 1，默认关闭。 |
| `cluster_ext_slurm_job_detail_jobs_discovered` | 本轮发现并尝试维护 detail cache 的 job 数。 |
| `cluster_ext_slurm_job_detail_cache_entries` | exporter 当前 job detail 缓存条目数。 |
| `cluster_ext_slurm_job_detail_cache_hits` | 本轮命中 job detail 缓存的 job 数。 |
| `cluster_ext_slurm_job_detail_query_failures` | 本轮 job detail 查询或解析失败的 job 数。 |

说明：

- 该 collector 应只运行少量实例，避免每个计算节点都访问 Slurm controller。
- `job_detail_cache_path` 只持久化已解析出的静态 detail label，不持久化临时失败缓存；查询失败仍按 `job_detail_failed_retry_ttl` 内存重试。
- 残留任务进程判断建议用节点侧 `node_ext_slurm_job_processes` 和集群侧 `cluster_ext_slurm_job_state{state="running"}` 在 Prometheus 里组合。

## slurm_acct collector

该 collector 由 `cluster-metrics-exporter` 使用，默认在 `configs/cluster.yaml` 中启用；节点侧配置中默认关闭。它用于低频查询 Slurm accounting 里的终态作业，并兼容输出 OOM 指标。

配置：

```yaml
slurm_acct:
  enabled: true
  interval: 300s
  timeout: 30s
  sacct: "sacct"
  since: "24h"
  include_states:
    - BOOT_FAIL
    - CANCELLED
    - COMPLETED
    - DEADLINE
    - FAILED
    - NODE_FAIL
    - OUT_OF_MEMORY
    - PREEMPTED
    - TIMEOUT
    - LAUNCH_FAILED
    - RECONFIG_FAIL
    - REVOKED
    - SPECIAL_EXIT
    - OOM
  terminal_cache_ttl: 720h
  terminal_cache_path: /var/lib/cluster-metrics-exporter/slurm_terminal_job_cache.json
```

执行命令：

```bash
sacct -S <start> -a --state=<include_states> --format=JobID,ArrayJobID,ArrayTaskID,JobName,User,State,ExitCode,NodeList,Submit,Start,End,Elapsed,AllocCPUS,ReqMem,Partition --parsable2 --noheader --delimiter=<US>
```

collector 会优先把 `include_states` 下推给 `sacct --state`，避免先拉取所有作业再在 exporter 内过滤；`OOM` 是 exporter 兼容别名，不会传给 `sacct --state`。如果现场 `sacct` 不支持 `ArrayJobID/ArrayTaskID`、`--delimiter` 或某些 state 参数，collector 会回退到旧字段、默认 `|` 分隔或无 state 过滤，并通过字段数和状态校验跳过异常行。首次成功后会在 exporter 进程内缓存兼容查询方式，后续采集不再重复探测。

采集内容：

```text
cluster_ext_slurm_oom_jobs_total
cluster_ext_slurm_oom_job_info{job_id="12345",array_job_id="",array_task_id="",job_name="train",user="alice",state="out_of_memory",exit_code="0:125",nodes="gnode01"}
cluster_ext_slurm_acct_job_info{job_id="12345",array_job_id="",array_task_id="",job_name="train",user="alice",state="completed",exit_code="0:0",nodes="gnode01",partition="gpu",req_mem="80G"}
cluster_ext_slurm_acct_job_info{job_id="153809_1",array_job_id="153809",array_task_id="1",job_name="array-task",user="alice",state="completed",exit_code="0:0",nodes="anode50",partition="cpu",req_mem="4G"}
cluster_ext_slurm_acct_job_submit_timestamp_seconds{job_id="12345",array_job_id="",array_task_id="",job_name="train",user="alice",state="completed",exit_code="0:0",nodes="gnode01",partition="gpu",req_mem="80G"}
cluster_ext_slurm_acct_job_start_timestamp_seconds{job_id="12345",job_name="train",user="alice",state="completed",exit_code="0:0",nodes="gnode01",partition="gpu",req_mem="80G"}
cluster_ext_slurm_acct_job_end_timestamp_seconds{job_id="12345",job_name="train",user="alice",state="completed",exit_code="0:0",nodes="gnode01",partition="gpu",req_mem="80G"}
cluster_ext_slurm_acct_job_elapsed_seconds{job_id="12345",job_name="train",user="alice",state="completed",exit_code="0:0",nodes="gnode01",partition="gpu",req_mem="80G"}
cluster_ext_slurm_acct_job_alloc_cpus{job_id="12345",job_name="train",user="alice",state="completed",exit_code="0:0",nodes="gnode01",partition="gpu",req_mem="80G"}
cluster_ext_slurm_acct_job_step_info{job_id="12345",step_id="0",job_name="hydra_bstrap_proxy",state="failed",exit_code="5:0",nodes="gnode01"}
cluster_ext_slurm_acct_terminal_cache_entries
cluster_ext_slurm_acct_query_window_seconds
cluster_ext_slurm_acct_parse_bad_rows_total
```

说明：

- `since` 支持 Go duration，例如 `24h` 或 `2h`；duration 会转换为精确到秒的 `sacct -S` 起始时间。也可以直接写 `YYYY-MM-DD` 这类 `sacct -S` 能接受的值。
- `include_states` 控制哪些终态作业写入缓存；同一个 job_id 写入缓存后，在 `terminal_cache_ttl` 内不会重复从 `sacct` 展开。
- 大集群上如果 `slurm_acct` 超时，优先缩短 `since`、增大 `timeout`，并确认诊断输出里的 `sacct` 命令带有 `--state`。该过滤能显著降低 accounting 查询输出量。
- Slurm 官方终态 base state 包括 `BOOT_FAIL/CANCELLED/COMPLETED/DEADLINE/FAILED/NODE_FAIL/OUT_OF_MEMORY/PREEMPTED/TIMEOUT`。`PENDING/RUNNING/SUSPENDED` 不是终态。
- 由于 `sacct/squeue` 有时会把 flag 作为 state 展示，默认还兼容缓存 `LAUNCH_FAILED/RECONFIG_FAIL/REVOKED/SPECIAL_EXIT`，以及现场常见的 `OOM` 简写。
- `terminal_cache_path` 是终态作业缓存落盘路径。老配置缺少该字段时会自动使用默认路径；设置为 `"-"` 可禁用落盘。
- OOM 兼容指标仍保留，判定目前看 `State` 包含 `OOM/OUT_OF_MEMORY`，或 `ExitCode` 以 `137:` 开头。
- 数字 job step（例如 `12345.0`）的非完成终态会额外输出 `cluster_ext_slurm_acct_job_step_info`，包括 `FAILED`、`CANCELLED`、`NODE_FAIL`、`TIMEOUT` 与 OOM；`.batch`、`.extern` 和正常完成的 step 不输出。该指标复用同一次 `sacct` 查询，不增加 Slurm 查询次数。
- 该 collector 不应部署在每个计算节点。

## users collector

配置：

```yaml
users:
  enabled: true
  interval: 300s
  timeout: 10s
  collect_login_sessions: false
  collect_login_history: false
  login_history_limit: 100
  collect_zombie_processes: false
```

参数：

- `collect_login_sessions`：是否统计当前节点登录 session。默认关闭；开启后输出总数、按用户/来源聚合和当前 session 明细。
- `collect_login_history`：是否通过 `last -w` 读取本机登录历史。默认关闭，建议只在登录节点开启。
- `login_history_limit`：每轮最多读取多少条 `last -w` 历史记录，默认 `100`。
- `collect_zombie_processes`：是否额外通过 `ps` 统计 zombie 总数。默认关闭，因为 system collector 已经有 `node_processes_zombie`。

数据来源：

- `who`
- 可选 `last -Fw -n <login_history_limit>`，不支持 `-F` 时回退到 `last -w -n <login_history_limit>`
- 可选 `ps -eo user=,stat=`

采集内容：

```text
node_ext_user_login_sessions_total
node_ext_user_login_sessions{user="alice"}
node_ext_user_login_sessions_by_source{source="192.168.1.10"}
node_ext_user_login_session_info{user="alice",tty="pts/0",source="192.168.1.10",session="1"}
node_ext_user_login_session_start_timestamp_seconds{user="alice",tty="pts/0",source="192.168.1.10",session="1"}
node_ext_user_login_history_entries_total
node_ext_user_login_history_sessions{user="alice"}
node_ext_user_login_history_sessions_by_source{source="192.168.1.10"}
node_ext_user_login_history_session_info{user="alice",tty="pts/0",source="192.168.1.10",status="closed",session="1"}
node_ext_user_login_history_session_start_timestamp_seconds{user="alice",tty="pts/0",source="192.168.1.10",status="closed",session="1"}
node_ext_user_login_history_session_logout_timestamp_seconds{user="alice",tty="pts/0",source="192.168.1.10",status="closed",session="1"}
node_ext_user_login_history_session_duration_seconds{user="alice",tty="pts/0",source="192.168.1.10",status="closed",session="1"}
node_ext_user_last_login_timestamp_seconds{user="alice"}
node_ext_user_zombie_processes_total
```

说明：

- `node_ext_user_login_session_info` 表示当前登录 session，值固定为 1。`source` 来自 `who` 输出的来源字段；本地登录标记为 `local`。
- `session` 是本轮 `who` 输出中的序号，只用于区分同一用户同一来源的多个 session，不保证跨采集周期稳定。
- `node_ext_user_login_history_session_info` 的 `status` 取值包括 `active/closed/down/crash/no_logout/unknown`。
- `node_ext_user_login_history_*` 来自本机 `/var/log/wtmp`，只代表该节点能看到的登录历史，不代表 LDAP/SSSD 全局登录历史。
- 不做长期未登录用户判断。
- LDAP/SSSD 集群里的用户状态应从 LDAP、登录节点审计日志或 Slurm accounting 侧统一判断。

## gpfs_api collector

`gpfs_api` 是集群侧 collector，适合放在 `cluster-metrics-exporter` 上运行。它通过 IBM Spectrum Scale / GPFS perfmon REST API 获取集群级和节点级 IO 指标，逻辑来自 `example/gpfs_api_textfile_*.py`，但已改为 Go 原生采集，不再依赖 Python textfile。

配置：

```yaml
gpfs_api:
  enabled: false
  interval: 30s
  timeout: 20s
  instances:
    - name: default
      base_url: https://127.0.0.1:443/scalemgmt/v2/perfmon/data
      username: ""
      password: ""
      username_env: GPFS_API_USER
      password_env: GPFS_API_PASSWORD
      bucket_size: 30
      insecure_skip_verify: true
      node_key_separator: "|"
      node_key_index: 0
      headers: {}
      query_groups: []
  metric_names:
    read_ops: gpfs_nsdds_read_ops
    write_ops: gpfs_nsdds_write_ops
    bytes_read: gpfs_nsdds_bytes_read
    bytes_written: gpfs_nsdds_bytes_written
    queue_wait_read: gpfs_nsdds_tot_queue_wait_rd
    queue_wait_write: gpfs_nsdds_tot_queue_wait_wr
  latency_scale: 1
  management:
    enabled: true
    refresh_interval: 5m
    timeout: 20s
    filesystems: []
    collect_filesets: true
  quota:
    enabled: false
    refresh_interval: 24h
    timeout: 2m
    filesystems: []
    filesets:
      - home
    include_types:
      - USR
      - GRP
      - FILESET
    block_unit_bytes: 1024
    max_pages: 200
    max_entries: 100000
    emit_zero_limits: true
    emit_zero_usage: true
  recovery_groups:
    enabled: true
    refresh_interval: 5m
    timeout: 30s
    max_groups: 100
  physical_disks:
    enabled: false
    refresh_interval: 10m
    timeout: 2m
    max_groups: 100
    max_disks: 2000
  identity_cache:
    enabled: false
    command: getent
    positive_ttl: 168h
    negative_ttl: 1h
    persist_path: /var/lib/cluster-metrics-exporter/gpfs_identity_cache.json
    max_lookups_per_collect: 500
```

参数：

- `instances`：GPFS API 实例列表。多个集群可以放多个 instance。
- `name`：实例名，会作为 `cluster` label。
- `base_url`：perfmon data API 地址，例如 `https://127.0.0.1:443/scalemgmt/v2/perfmon/data`。
- `username` / `password`：直接写入配置的 Basic Auth 账号密码。一般不建议使用。
- `username_env` / `password_env`：从环境变量读取账号密码，优先级低于直接配置的 `username` / `password`。
- `bucket_size`：API 查询窗口 bucket 秒数。脚本默认是 `30`。
- `insecure_skip_verify`：是否跳过 HTTPS 证书校验。自签证书环境通常需要设为 `true`。
- `node_key_separator`：API `legend.keys[0]` 拆分节点名时使用的分隔符。脚本等价于按 `|` 拆分。
- `node_key_index`：拆分后取第几个字段作为节点名。脚本等价于 `0`。
- `headers`：额外 HTTP header。
- `query_groups`：自定义 API 查询分组。为空时会把 6 个原始指标合并成一次 API 请求；如果某些 GPFS 环境不支持合并查询，可以手动拆成多组。
- `metric_names`：原始 perfmon 指标名映射。不同 GPFS 版本或现场模板有差异时改这里。
- `latency_scale`：队列等待时间转换到 seconds 的倍率。默认 `1`，如果 API 返回毫秒可设为 `0.001`。
- `gpfs_api` 只采 perfmon IO/latency；`management`、`quota`、`recovery_groups`、`physical_disks` 会注册成独立 collector，可分别配置采集间隔、timeout 和 Prometheus endpoint。
- `management`：低频采集 `/filesystems`、`/filesystems/{fs}`、`/filesystems/{fs}/pools/{pool}` 和 fileset 列表。`filesystems` 为空时自动发现。
- `management.timeout`：`gpfs_api_management` 单次采集超时。
- `quota`：低频采集 quota。默认关闭，建议确认指标基数后开启。`filesets` 指定 `home` 这类 fileset；为空时采文件系统级 quota。
- quota 指标带有 `quota_scope` 标签：请求 `/filesystems/{fs}/quotas` 时为 `filesystem`，请求 `/filesystems/{fs}/filesets/{fileset}/quotas` 时为 `fileset`。`quota_type=FILESET` 仅表示 quota 对象类型，不表示 quota scope；filesystem-level 下 `fileset=""` 是合法值。
- `quota.refresh_interval`：quota 缓存刷新周期，推荐 `24h`。
- `quota.timeout`：`gpfs_api_quota` 单次采集超时，quota 用户多时建议 `2m` 或更高。
- `quota.block_unit_bytes`：quota 返回的 block 字段单位换算到 bytes 的倍率。当前 GPFS API 中 `1073741824` 代表 1024G，所以默认按 KiB 处理，设为 `1024`。
- `quota.max_pages`：分页最大读取页数。API 返回 `paging.next` 时会继续抓下一页，避免用户数超过 1000 时漏数据。
- `quota.max_entries`：单次最多输出 quota 对象数量，防止用户/组过多导致指标过载。
- `recovery_groups`：低频采集 `/gnr/recoverygroups` 和各 RG 详情，输出 RG 容量、已用、空闲、pdisk/vdisk/node 数。
- `recovery_groups.timeout`：`gpfs_api_recovery_groups` 单次采集超时。
- `physical_disks`：低频采集 `/gnr/recoverygroups/{rg}/pdisks/{pdisk}`，输出底层 pdisk 健康、容量、IO、错误计数和路径状态。默认关闭，建议先用 `--diagnose-collector gpfs_api_physical_disks` 确认接口压力。
- `physical_disks.timeout`：`gpfs_api_physical_disks` 单次采集超时。
- `identity_cache`：quota 的 `USR`/`GRP` 对象名通常是 UID/GID。开启后用 `getent passwd <uid>` 或 `getent group <gid>` 解析名称，并按 TTL 缓存到本地 JSON；新 UID/GID 未命中时才查询。

默认查询等价于：

```text
metrics gpfs_nsdds_read_ops,gpfs_nsdds_write_ops,gpfs_nsdds_bytes_read,gpfs_nsdds_bytes_written,gpfs_nsdds_tot_queue_wait_rd,gpfs_nsdds_tot_queue_wait_wr last 1 bucket_size 30
```

计算口径：

```text
read_iops = gpfs_nsdds_read_ops / bucket_size
write_iops = gpfs_nsdds_write_ops / bucket_size
read_bps = gpfs_nsdds_bytes_read / bucket_size
write_bps = gpfs_nsdds_bytes_written / bucket_size
read_latency_seconds = gpfs_nsdds_tot_queue_wait_rd / gpfs_nsdds_read_ops * latency_scale
write_latency_seconds = gpfs_nsdds_tot_queue_wait_wr / gpfs_nsdds_write_ops * latency_scale
```

采集内容：

```text
cluster_ext_gpfs_api_instances_configured
cluster_ext_gpfs_api_scrape_up{cluster}
cluster_ext_gpfs_api_scrape_error{cluster,reason}
cluster_ext_gpfs_api_bucket_size_seconds{cluster}
cluster_ext_gpfs_api_bucket_end_timestamp_seconds{cluster}
cluster_ext_gpfs_api_scrape_timestamp_seconds{cluster}
cluster_ext_gpfs_api_cluster_read_iops{cluster}
cluster_ext_gpfs_api_cluster_write_iops{cluster}
cluster_ext_gpfs_api_cluster_overall_iops{cluster}
cluster_ext_gpfs_api_cluster_read_bps{cluster}
cluster_ext_gpfs_api_cluster_write_bps{cluster}
cluster_ext_gpfs_api_cluster_overall_bps{cluster}
cluster_ext_gpfs_api_cluster_read_latency_seconds{cluster}
cluster_ext_gpfs_api_cluster_write_latency_seconds{cluster}
cluster_ext_gpfs_api_node_read_iops{cluster,node}
cluster_ext_gpfs_api_node_write_iops{cluster,node}
cluster_ext_gpfs_api_node_overall_iops{cluster,node}
cluster_ext_gpfs_api_node_read_bps{cluster,node}
cluster_ext_gpfs_api_node_write_bps{cluster,node}
cluster_ext_gpfs_api_node_overall_bps{cluster,node}
cluster_ext_gpfs_api_node_read_latency_seconds{cluster,node}
cluster_ext_gpfs_api_node_write_latency_seconds{cluster,node}
cluster_ext_gpfs_api_management_scrape_up{cluster}
cluster_ext_gpfs_api_filesystem_info{cluster,filesystem,version,type,mountpoint}
cluster_ext_gpfs_api_filesystem_mounted{cluster,filesystem,mountpoint,status}
cluster_ext_gpfs_api_filesystem_readonly{cluster,filesystem}
cluster_ext_gpfs_api_filesystem_block_size_bytes{cluster,filesystem}
cluster_ext_gpfs_api_filesystem_nodes_configured{cluster,filesystem}
cluster_ext_gpfs_api_filesystem_disks{cluster,filesystem}
cluster_ext_gpfs_api_filesystem_pools{cluster,filesystem}
cluster_ext_gpfs_api_filesystem_mounted_nodes{cluster,filesystem,mode}
cluster_ext_gpfs_api_filesystem_quota_accounting_enabled{cluster,filesystem,type}
cluster_ext_gpfs_api_filesystem_quota_enforced{cluster,filesystem,type}
cluster_ext_gpfs_api_storage_pools_scrape_up{cluster,filesystem}
cluster_ext_gpfs_api_storage_pools{cluster,filesystem}
cluster_ext_gpfs_api_storage_pool_info{cluster,filesystem,pool}
cluster_ext_gpfs_api_storage_pool_data_total_bytes{cluster,filesystem,pool}
cluster_ext_gpfs_api_storage_pool_data_free_bytes{cluster,filesystem,pool}
cluster_ext_gpfs_api_storage_pool_data_used_bytes{cluster,filesystem,pool}
cluster_ext_gpfs_api_storage_pool_data_usage_ratio{cluster,filesystem,pool}
cluster_ext_gpfs_api_storage_pool_metadata_total_bytes{cluster,filesystem,pool}
cluster_ext_gpfs_api_storage_pool_metadata_free_bytes{cluster,filesystem,pool}
cluster_ext_gpfs_api_storage_pool_metadata_used_bytes{cluster,filesystem,pool}
cluster_ext_gpfs_api_storage_pool_metadata_usage_ratio{cluster,filesystem,pool}
cluster_ext_gpfs_api_filesets{cluster,filesystem}
cluster_ext_gpfs_api_fileset_info{cluster,filesystem,fileset}
cluster_ext_gpfs_api_recovery_group_capacity_bytes{cluster,recovery_group}
cluster_ext_gpfs_api_recovery_group_used_bytes{cluster,recovery_group}
cluster_ext_gpfs_api_recovery_group_free_bytes{cluster,recovery_group}
cluster_ext_gpfs_api_recovery_group_usage_ratio{cluster,recovery_group}
cluster_ext_gpfs_api_recovery_group_pdisks{cluster,recovery_group}
cluster_ext_gpfs_api_recovery_group_vdisks{cluster,recovery_group}
cluster_ext_gpfs_api_recovery_group_nodes{cluster,recovery_group}
cluster_ext_gpfs_api_pdisk_ok{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_state{cluster,recovery_group,pdisk,state,health_state,state_info}
cluster_ext_gpfs_api_pdisk_info{cluster,recovery_group,pdisk,server,location,serial,product,hardware_type,wwn,vendor,fru,revision,declustered_array}
cluster_ext_gpfs_api_pdisk_capacity_bytes{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_free_bytes{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_usage_ratio{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_read_bytes_total{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_written_bytes_total{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_reads_total{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_writes_total{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_io_errors_total{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_media_errors_total{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_checksum_errors_total{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_path_errors_total{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_io_timeouts_total{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_paths_active{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_pdisk_paths_total{cluster,recovery_group,pdisk}
cluster_ext_gpfs_api_quota_entries{cluster,filesystem,fileset,quota_scope,quota_type}
cluster_ext_gpfs_api_quota_pages{cluster,filesystem,fileset,quota_scope}
cluster_ext_gpfs_api_quota_pages_limited{cluster,filesystem,fileset,quota_scope}
cluster_ext_gpfs_api_quota_block_usage_bytes{cluster,filesystem,fileset,quota_scope,quota_type,object,object_name}
cluster_ext_gpfs_api_quota_block_quota_bytes{cluster,filesystem,fileset,quota_scope,quota_type,object,object_name}
cluster_ext_gpfs_api_quota_block_limit_bytes{cluster,filesystem,fileset,quota_scope,quota_type,object,object_name}
cluster_ext_gpfs_api_quota_files_usage{cluster,filesystem,fileset,quota_scope,quota_type,object,object_name}
cluster_ext_gpfs_api_quota_files_quota{cluster,filesystem,fileset,quota_scope,quota_type,object,object_name}
cluster_ext_gpfs_api_quota_files_limit{cluster,filesystem,fileset,quota_scope,quota_type,object,object_name}
```

验证：

```bash
export GPFS_API_USER='your-user'
export GPFS_API_PASSWORD='your-password'
./dist/cluster-metrics-exporter-linux-amd64 --config configs/cluster.yaml --diagnose --diagnose-command-output
```

`--diagnose` 会显示实际请求的 URL、耗时、返回字节数和错误；metrics 仍输出到 stdout。
`headers` 和 `query_groups` 也可以通过 `--config-ui` 交互式编辑。

### GPFS IO 和 IB 物理速率联动定位

GPFS API 能提供集群级和节点级 GPFS IO：

```text
cluster_ext_gpfs_api_node_read_bps{cluster,node}
cluster_ext_gpfs_api_node_write_bps{cluster,node}
```

在 GPFS 走 IB 的集群中，可以将 GPFS 节点级 IO、IB 物理端口速率和节点侧 Slurm 本地任务信息放在同一 Grafana 视图里做近似定位：

1. 先用 `cluster_ext_gpfs_api_node_read_bps` / `cluster_ext_gpfs_api_node_write_bps` 找出 GPFS IO 高的节点。
2. 再用交换机物理端口 counter 计算出的 `cluster_ext_ib_physical_rx_bytes_per_second` / `cluster_ext_ib_physical_tx_bytes_per_second` 判断该节点真实 IB 物理链路是否同步升高。
3. 最后用节点侧 `node_ext_slurm_job_local_info`、`node_ext_slurm_program_job_command_info`、`node_ext_slurm_job_processes` 和 `/proc/<pid>/io` 聚合指标查看当时有哪些 job/user/program。

方向通常可按如下理解：

```text
计算节点读 GPFS -> 节点 IB RX 增加 -> 交换机对端 PortXmitData 增加
计算节点写 GPFS -> 节点 IB TX 增加 -> 交换机对端 PortRcvData 增加
```

注意事项：

- IB 物理链路流量不等于 GPFS 流量。MPI、NCCL、UCX/libfabric、RDMA verbs、GPFS 都可能共享同一 IB fabric。
- 如果 GPFS API 只有 1-2 GB/s，而 IB 物理链路明显更高，应优先怀疑 MPI/RDMA 计算通信，而不是 GPFS。
- 当前 exporter 的 Slurm `/proc/<pid>/io` 指标只能做用户/job 的文件 IO 近似归因，不能严格代表 GPFS 用户级归因。
- 如果同一节点同时存在多个 job/user，只能给候选列表和相关性判断；严格 per-user GPFS 归因需要 GPFS 原生用户维度指标或额外 tracing/eBPF 方案。

建议 Grafana 上区分三类面板：

- GPFS 节点 IO：`cluster_ext_gpfs_api_node_*_bps`
- 真实 IB 物理链路：`cluster_ext_ib_physical_*`
- 节点本机任务上下文：`node_ext_slurm_*`、`node_ext_slurm_program_*`

不要把 `node_ext_ib_port_*` 直接作为所有节点的真实物理线速依据；它是节点本机 HCA/sysfs 视角，部分硬件/驱动批次可能与交换机物理端口口径不一致。

## gpfs collector

配置：

```yaml
gpfs:
  enabled: false
  interval: 1m0s
  timeout: 10s
  command: /usr/lpp/mmfs/bin/mmpmon
  filesystems: []
  collect_fs_io: true
  collect_loc_io: true
  include_mmpmon_node_label: false
```

说明：

- 节点侧 collector，可执行 `echo "once fs_io_s" | mmpmon -p -s` 读取本机 GPFS 文件系统逻辑 IO counter，也可执行 `echo "once loc_io_s" | mmpmon -s` 读取本机 remote/local GPFS IO counter。
- 每次 exporter 调度只采样一次，不在 collector 内部 sleep；第二次及后续采集会用本次和上次 counter 差值除以实际时间间隔，输出过去一个采集周期内的平均速率。
- `command`：`mmpmon` 路径。默认 `/usr/lpp/mmfs/bin/mmpmon`。
- `filesystems`：只输出指定 GPFS 文件系统；空列表表示输出 `mmpmon` 返回的全部文件系统。对 `loc_io_s`，非空时会按文件系统执行 `once loc_io_s f fs <filesystem>`。
- `collect_fs_io`：是否采集 `fs_io_s` 口径，默认 `true`。这个口径更接近客户端看到的文件系统逻辑读写，读方向可能受 pagepool/cache/预读/重复读取影响，不能直接和存储后端吞吐闭合。
- `collect_loc_io`：是否采集 `loc_io_s` 口径，默认 `true`。exporter 会输出 total 中拆出的 remote/local counter，其中 remote 更适合做计算节点对 GPFS 后端压力的客户端侧归因参考。
- `include_mmpmon_node_label`：是否把 `mmpmon` 输出里的原始 `name` 加为 `mmpmon_node` 标签，默认 `false`。通常 Prometheus 已经有 `instance`/relabel 后的 `node` 标签，默认关闭可减少标签基数和避免 `cnode01-ib0` 这类名字影响关联。
- 现在 GPFS 挂载会被 filesystem collector 当普通文件系统采集容量和健康状态。
- 后续可以接入 `mmlsfs`、`mmdf`、`mmhealth`、`mmdiag` 等命令采集 GPFS 专有状态。

采集字段来自 `fs_io_s`：

```text
_br_  -> read bytes counter
_bw_  -> write bytes counter
_rdc_ -> read operation counter
_wc_  -> write operation counter
_t_/_tu_ -> sample timestamp
```

`loc_io_s` 字段会拆成 local 和 remote：

```text
remote_read_bytes  = bytes read    - local bytes read
remote_write_bytes = bytes written - local bytes written
remote_reads       = reads         - local reads
remote_writes      = writes        - local writes
timestamp          -> timestamp seconds/useconds
```

输出指标：

```text
node_ext_gpfs_scrape_up
node_ext_gpfs_collect_error{source,reason}
node_ext_gpfs_filesystems
node_ext_gpfs_fs_read_bytes_total{filesystem}
node_ext_gpfs_fs_write_bytes_total{filesystem}
node_ext_gpfs_fs_reads_total{filesystem}
node_ext_gpfs_fs_writes_total{filesystem}
node_ext_gpfs_fs_read_bytes_per_second{filesystem}
node_ext_gpfs_fs_write_bytes_per_second{filesystem}
node_ext_gpfs_fs_read_iops{filesystem}
node_ext_gpfs_fs_write_iops{filesystem}
node_ext_gpfs_loc_io_records
node_ext_gpfs_remote_read_bytes_total{filesystem,pool,gpfs_cluster}
node_ext_gpfs_remote_write_bytes_total{filesystem,pool,gpfs_cluster}
node_ext_gpfs_local_read_bytes_total{filesystem,pool,gpfs_cluster}
node_ext_gpfs_local_write_bytes_total{filesystem,pool,gpfs_cluster}
node_ext_gpfs_remote_reads_total{filesystem,pool,gpfs_cluster}
node_ext_gpfs_remote_writes_total{filesystem,pool,gpfs_cluster}
node_ext_gpfs_local_reads_total{filesystem,pool,gpfs_cluster}
node_ext_gpfs_local_writes_total{filesystem,pool,gpfs_cluster}
node_ext_gpfs_remote_read_bytes_per_second{filesystem,pool,gpfs_cluster}
node_ext_gpfs_remote_write_bytes_per_second{filesystem,pool,gpfs_cluster}
node_ext_gpfs_local_read_bytes_per_second{filesystem,pool,gpfs_cluster}
node_ext_gpfs_local_write_bytes_per_second{filesystem,pool,gpfs_cluster}
node_ext_gpfs_remote_read_iops{filesystem,pool,gpfs_cluster}
node_ext_gpfs_remote_write_iops{filesystem,pool,gpfs_cluster}
node_ext_gpfs_local_read_iops{filesystem,pool,gpfs_cluster}
node_ext_gpfs_local_write_iops{filesystem,pool,gpfs_cluster}
```

首次采集只建立 baseline，不输出 `*_per_second` / `*_iops`；等待一个 `interval` 后第二次采集才会出现速率。

## 故障隔离

如果某个命令不存在，例如节点没有 `nvidia-smi`、`ipmitool` 或 `scontrol`，对应 collector 会失败并输出：

```text
node_ext_exporter_collector_up{collector="nvidia"} 0
```

其他 collector 不受影响。

## 快速验证

```bash
./dist/node-metrics-exporter-linux-amd64 --config configs/node.yaml --print-metrics | head
./dist/node-metrics-exporter-linux-amd64 --config configs/node.yaml --print-metrics | grep node_ext_node_filesystem_mount
./dist/cluster-metrics-exporter-linux-amd64 --config configs/cluster.yaml --print-metrics | grep cluster_ext_slurm
./dist/node-metrics-exporter-linux-amd64 --config configs/node.yaml --diagnose >/tmp/node.metrics
./dist/cluster-metrics-exporter-linux-amd64 --config configs/cluster.yaml --diagnose --diagnose-collector gpfs_api_quota --diagnose-command-output
```

后台服务验证：

```bash
./dist/node-metrics-exporter-linux-amd64 --config configs/node.yaml
curl http://127.0.0.1:9108/healthz
curl http://127.0.0.1:9108/metrics | head
```
