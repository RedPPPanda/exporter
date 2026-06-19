#!/usr/bin/env python3
import os
import re
import pwd
import time
import socket
import tempfile
from pathlib import Path
from collections import defaultdict

INTERVAL = int(os.environ.get("HPC_JOB_INTERVAL", "15"))
TEXTFILE_DIR = Path(os.environ.get("HPC_JOB_TEXTFILE_DIR", "/var/lib/node_exporter/textfile_collector"))
OUTPUT_FILE = TEXTFILE_DIR / "hpc_job_usage.prom"
CGROUP_ROOT_ENV = os.environ.get("HPC_JOB_CGROUP_ROOT", "auto")

NODE = socket.gethostname()
CLK_TCK = os.sysconf(os.sysconf_names["SC_CLK_TCK"])

uid_cache = {}
job_user_cache = {}
last_pid_state = {}
job_counters = defaultdict(lambda: {"cpu_seconds": 0.0, "read_bytes": 0, "write_bytes": 0})

def read_text(path):
    try:
        return Path(path).read_text()
    except Exception:
        return ""

def read_int(path):
    try:
        return int(Path(path).read_text().strip())
    except Exception:
        return 0

def detect_cgroup_root():
    if CGROUP_ROOT_ENV and CGROUP_ROOT_ENV != "auto":
        p = Path(CGROUP_ROOT_ENV)
        if p.exists():
            return p
    for c in [Path("/sys/fs/cgroup/system.slice/slurmstepd.scope"), Path("/sys/fs/cgroup/slurm")]:
        if c.exists() and list(c.glob("job_*")):
            return c
    for p in Path("/sys/fs/cgroup").rglob("job_*"):
        if p.is_dir():
            return p.parent
    return Path("/sys/fs/cgroup/system.slice/slurmstepd.scope")

CGROUP_ROOT = detect_cgroup_root()

def get_user(uid):
    if uid in uid_cache:
        return uid_cache[uid]
    try:
        user = pwd.getpwuid(uid).pw_name
    except Exception:
        user = str(uid)
    uid_cache[uid] = user
    return user

def parse_proc(pid):
    stat = read_text(f"/proc/{pid}/stat")
    status = read_text(f"/proc/{pid}/status")
    io = read_text(f"/proc/{pid}/io")
    if not stat or not status:
        return None

    fields = stat.split()
    if len(fields) < 22:
        return None

    try:
        utime = int(fields[13])
        stime = int(fields[14])
        starttime = int(fields[21])
    except Exception:
        return None

    uid = None
    rss_bytes = 0
    for line in status.splitlines():
        if line.startswith("Uid:"):
            try:
                uid = int(line.split()[1])
            except Exception:
                uid = None
        elif line.startswith("VmRSS:"):
            try:
                rss_bytes = int(line.split()[1]) * 1024
            except Exception:
                rss_bytes = 0

    read_bytes = 0
    write_bytes = 0
    for line in io.splitlines():
        if line.startswith("read_bytes:"):
            try:
                read_bytes = int(line.split()[1])
            except Exception:
                read_bytes = 0
        elif line.startswith("write_bytes:"):
            try:
                write_bytes = int(line.split()[1])
            except Exception:
                write_bytes = 0

    return {
        "uid": uid,
        "user": get_user(uid) if uid is not None else "unknown",
        "starttime": starttime,
        "cpu_seconds": (utime + stime) / CLK_TCK,
        "rss_bytes": rss_bytes,
        "read_bytes": read_bytes,
        "write_bytes": write_bytes,
    }

def find_jobs():
    jobs = {}
    if not CGROUP_ROOT.exists():
        return jobs

    for jobdir in CGROUP_ROOT.glob("job_*"):
        m = re.match(r"job_(\d+)$", jobdir.name)
        if not m:
            continue

        jobid = m.group(1)
        pids = set()

        for procs_file in jobdir.glob("step_*/user/task_*/cgroup.procs"):
            for line in read_text(procs_file).splitlines():
                line = line.strip()
                if line.isdigit():
                    pids.add(int(line))

        jobs[jobid] = {
            "jobdir": jobdir,
            "pids": pids,
            "memory_current_bytes": read_int(jobdir / "memory.current"),
        }

    return jobs

def prom_escape(value):
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")

def labels(jobid, user):
    return f'node="{prom_escape(NODE)}",jobid="{prom_escape(jobid)}",user="{prom_escape(user)}"'

def collect_once():
    start = time.time()
    jobs = find_jobs()
    current_pid_keys = set()
    gauges = {}
    proc_counts = {}

    for jobid, meta in jobs.items():
        rss_total = 0
        proc_count = 0
        user_rss = defaultdict(int)

        for pid in meta["pids"]:
            info = parse_proc(pid)
            if not info:
                continue

            key = (pid, info["starttime"])
            current_pid_keys.add(key)

            proc_count += 1
            rss_total += info["rss_bytes"]
            user_rss[info["user"]] += info["rss_bytes"]

            old = last_pid_state.get(key)
            if old:
                dcpu = info["cpu_seconds"] - old["cpu_seconds"]
                dread = info["read_bytes"] - old["read_bytes"]
                dwrite = info["write_bytes"] - old["write_bytes"]
                if dcpu > 0:
                    job_counters[jobid]["cpu_seconds"] += dcpu
                if dread > 0:
                    job_counters[jobid]["read_bytes"] += dread
                if dwrite > 0:
                    job_counters[jobid]["write_bytes"] += dwrite

            last_pid_state[key] = {
                "jobid": jobid,
                "user": info["user"],
                "cpu_seconds": info["cpu_seconds"],
                "read_bytes": info["read_bytes"],
                "write_bytes": info["write_bytes"],
            }

        if user_rss:
            user = max(user_rss.items(), key=lambda x: x[1])[0]
            job_user_cache[jobid] = user
        else:
            user = job_user_cache.get(jobid, "unknown")

        if proc_count > 0 or meta["memory_current_bytes"] > 0:
            gauges[jobid] = {
                "user": user,
                "rss_bytes": rss_total,
                "memory_current_bytes": meta["memory_current_bytes"],
            }
            proc_counts[jobid] = {
                "user": user,
                "processes": proc_count,
            }

    for key in list(last_pid_state.keys()):
        if key not in current_pid_keys:
            del last_pid_state[key]

    return gauges, proc_counts, time.time() - start

def write_prom_file(gauges, proc_counts, duration):
    TEXTFILE_DIR.mkdir(parents=True, exist_ok=True)
    now = time.time()
    lines = []

    lines.append("# HELP hpc_job_cpu_seconds_total Total CPU seconds used by Slurm job user processes on this node.")
    lines.append("# TYPE hpc_job_cpu_seconds_total counter")
    for jobid, counter in sorted(job_counters.items()):
        user = job_user_cache.get(jobid, gauges.get(jobid, {}).get("user", "unknown"))
        lines.append(f'hpc_job_cpu_seconds_total{{{labels(jobid, user)}}} {counter["cpu_seconds"]:.6f}')

    lines.append("# HELP hpc_job_io_read_bytes_total Total read bytes used by Slurm job user processes on this node.")
    lines.append("# TYPE hpc_job_io_read_bytes_total counter")
    for jobid, counter in sorted(job_counters.items()):
        user = job_user_cache.get(jobid, gauges.get(jobid, {}).get("user", "unknown"))
        lines.append(f'hpc_job_io_read_bytes_total{{{labels(jobid, user)}}} {counter["read_bytes"]}')

    lines.append("# HELP hpc_job_io_write_bytes_total Total write bytes used by Slurm job user processes on this node.")
    lines.append("# TYPE hpc_job_io_write_bytes_total counter")
    for jobid, counter in sorted(job_counters.items()):
        user = job_user_cache.get(jobid, gauges.get(jobid, {}).get("user", "unknown"))
        lines.append(f'hpc_job_io_write_bytes_total{{{labels(jobid, user)}}} {counter["write_bytes"]}')

    lines.append("# HELP hpc_job_memory_rss_bytes Sum of process VmRSS for Slurm job user processes on this node. May over-count shared pages.")
    lines.append("# TYPE hpc_job_memory_rss_bytes gauge")
    for jobid, g in sorted(gauges.items()):
        lines.append(f'hpc_job_memory_rss_bytes{{{labels(jobid, g["user"])}}} {g["rss_bytes"]}')

    lines.append("# HELP hpc_job_memory_current_bytes Current cgroup memory.current for Slurm job on this node. Prefer this for OOM risk analysis.")
    lines.append("# TYPE hpc_job_memory_current_bytes gauge")
    for jobid, g in sorted(gauges.items()):
        lines.append(f'hpc_job_memory_current_bytes{{{labels(jobid, g["user"])}}} {g["memory_current_bytes"]}')

    lines.append("# HELP hpc_job_processes Current number of user processes in Slurm job cgroups on this node.")
    lines.append("# TYPE hpc_job_processes gauge")
    for jobid, p in sorted(proc_counts.items()):
        lines.append(f'hpc_job_processes{{{labels(jobid, p["user"])}}} {p["processes"]}')

    lines.append("# HELP hpc_job_collector_duration_seconds Time spent collecting HPC job metrics.")
    lines.append("# TYPE hpc_job_collector_duration_seconds gauge")
    lines.append(f'hpc_job_collector_duration_seconds{{node="{prom_escape(NODE)}"}} {duration:.6f}')

    lines.append("# HELP hpc_job_collector_last_success_timestamp_seconds Last successful collection timestamp.")
    lines.append("# TYPE hpc_job_collector_last_success_timestamp_seconds gauge")
    lines.append(f'hpc_job_collector_last_success_timestamp_seconds{{node="{prom_escape(NODE)}"}} {now:.0f}')

    data = "\n".join(lines) + "\n"
    fd, tmpname = tempfile.mkstemp(prefix=".hpc_job_usage.", suffix=".prom", dir=str(TEXTFILE_DIR))
    try:
        with os.fdopen(fd, "w") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmpname, OUTPUT_FILE)
    finally:
        try:
            os.unlink(tmpname)
        except FileNotFoundError:
            pass

def write_error_file():
    try:
        TEXTFILE_DIR.mkdir(parents=True, exist_ok=True)
        err_file = TEXTFILE_DIR / "hpc_job_usage_error.prom"
        err_file.write_text(
            "# HELP hpc_job_collector_error Collector error status.\n"
            "# TYPE hpc_job_collector_error gauge\n"
            f'hpc_job_collector_error{{node="{prom_escape(NODE)}"}} 1\n'
        )
    except Exception:
        pass

def main():
    while True:
        try:
            gauges, proc_counts, duration = collect_once()
            write_prom_file(gauges, proc_counts, duration)
        except Exception:
            write_error_file()
        time.sleep(INTERVAL)

if __name__ == "__main__":
    main()

