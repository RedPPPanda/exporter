#!/bin/bash
# ========================================
# Final OOM Collector for Prometheus
# Node-level + Slurm job-level OOM
# ========================================

# Prometheus textfile collector 输出目录
TEXTFILE_DIR="/var/lib/node_exporter/textfile_collector"
OOM_FILE="$TEXTFILE_DIR/oom.prom"

# -------------------------
# 节点级 OOM
# -------------------------
NODE_OOM_COUNT=$(dmesg | grep -c "Out of memory: Kill process")

# -------------------------
# Slurm 任务级 OOM
# -------------------------
# 查询最近 7 天的作业
START_DATE=$(date -d "7 day ago" +%F)

# 使用 Python3 解析 Slurm OOM 作业
SLURM_METRICS=$(python3 <<'EOF'
import subprocess
import os

metrics = []

START_DATE = os.environ.get("START_DATE", "")
cmd = ["sacct", "-S", START_DATE, "-a", "--format=JobID,JobName,State,ExitCode,NodeList", "--parsable2"]

try:
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    for line in result.stdout.splitlines()[2:]:
        parts = line.strip().split("|")
        if len(parts) < 4:
            continue
        jobid, jobname, state, exitcode = parts[0], parts[1], parts[2], parts[3]
        nodelist = parts[4] if len(parts) > 4 else ""
        if "OOM" in state or exitcode.startswith("137"):
            jobname_clean = jobname.replace('"','').replace('\\','')
            metrics.append(f'slurm_oom_job_total{{job="{jobid}",jobname="{jobname_clean}",node="{nodelist}"}} 1')
except Exception as e:
    metrics.append(f'# Error collecting Slurm OOM: {e}')

# 输出
if metrics:
    print("\n".join(metrics))
else:
    # 没有 OOM 作业时也输出一个 0 指标
    print("slurm_oom_job_total 0")
EOF
)

# -------------------------
# 写入统一 Prometheus 文件
# -------------------------
{
echo "# HELP node_oom_kills Number of OOM kills on this node"
echo "# TYPE node_oom_kills counter"
echo "node_oom_kills $NODE_OOM_COUNT"
echo ""
echo "# HELP slurm_oom_job_total Number of Slurm jobs killed by OOM"
echo "# TYPE slurm_oom_job_total counter"
echo "$SLURM_METRICS"
} > "$OOM_FILE"

