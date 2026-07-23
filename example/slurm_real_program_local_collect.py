#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# Replacement version: full /proc executable-path detection + curated HPC application rules + safe executable-name fallback.

import os
import re
import time
import pwd
import socket
import glob
import tempfile
import subprocess
import json
import shlex
import argparse
from collections import defaultdict, Counter

TEXTFILE_PATH = os.environ.get(
    "TEXTFILE_PATH",
    "/var/lib/node_exporter/textfile_collector/slurm_real_program_local.prom"
)

SQUEUE_BIN = os.environ.get("SQUEUE_BIN", "squeue")
SCONTROL_BIN = os.environ.get("SCONTROL_BIN", "scontrol")
CMD_TIMEOUT = int(os.environ.get("SLURM_REAL_PROGRAM_CMD_TIMEOUT", "8"))

# 和 squeue -h -t R,CG | wc -l 保持一致
ACTIVE_STATES = [
    x.strip() for x in os.environ.get("SLURM_ACTIVE_STATES", "R,CG").split(",")
    if x.strip()
]

# 生产默认输出 per-job 指标，用于 count(max by(cluster,jobid)(...)) 和作业明细
EXPORT_PER_JOB = os.environ.get("EXPORT_PER_JOB", "1") == "1"

# 默认不要真实 jobname，避免 Grafana 因 jobname 高基数炸图
EXPORT_REAL_JOBNAME = os.environ.get("EXPORT_REAL_JOBNAME", "0") == "1"

# 默认输出 user 维度，方便 Grafana 展示 program - user
EXPORT_PROGRAM_USER = os.environ.get("EXPORT_PROGRAM_USER", "1") == "1"

# 生产默认关闭脚本名 info，避免大量 *.py/*.R 文件名造成额外高基数；需要排查时临时 EXPORT_SCRIPT_INFO=1
EXPORT_SCRIPT_INFO = os.environ.get("EXPORT_SCRIPT_INFO", "0") == "1"

# 当某个用户在本节点有多个作业、但某个作业只采到 slurmstepd/bash 等包装进程时，
# 允许把该用户没有挂上 job 的“明确程序进程”（如 python/R/java）补挂到唯一未知作业。
# 默认只在“该用户唯一未知作业”时启用，避免误把登录 shell 里的程序算进多个作业。
USER_UNKNOWN_JOB_PROC_FALLBACK = os.environ.get("USER_UNKNOWN_JOB_PROC_FALLBACK", "1") == "1"

# 用 scontrol/show job、提交脚本做兜底，降低 other。
# 该版本默认不依赖 GPFS/NFS 共享缓存；CROSS_NODE_PROGRAM_CACHE 默认为 0。
# 也就是说：本节点没有真实进程时，优先通过 Slurm 元数据和提交脚本推断 program。
SCONTROL_JOB_FALLBACK = os.environ.get("SCONTROL_JOB_FALLBACK", "1") == "1"
SBATCH_SCRIPT_SCAN = os.environ.get("SBATCH_SCRIPT_SCAN", "1") == "1"
CROSS_NODE_PROGRAM_CACHE = os.environ.get("CROSS_NODE_PROGRAM_CACHE", "0") == "1"
REMOTE_CACHE_COPY_PROCESS_COUNT = os.environ.get("REMOTE_CACHE_COPY_PROCESS_COUNT", "1") == "1"
PROGRAM_CACHE_TTL_SECONDS = int(os.environ.get("SLURM_REAL_PROGRAM_CACHE_TTL_SECONDS", "1800"))
PROGRAM_CACHE_DIR = os.environ.get(
    "SLURM_REAL_PROGRAM_CACHE_DIR",
    "/var/tmp/slurm_real_program_cache"
)
MAX_SCRIPT_SCAN_BYTES = int(os.environ.get("SLURM_REAL_PROGRAM_MAX_SCRIPT_SCAN_BYTES", str(256 * 1024)))

# 对未进入白名单、但 /proc/<pid>/exe 能确认是真实本地二进制的程序，
# 使用其稳定可执行文件名作为 program，避免大量真实软件落入 other。
# 仅使用真实 exe 名，不使用输入文件名、脚本参数或样本名，控制标签基数。
GENERIC_EXECUTABLE_FALLBACK = os.environ.get("GENERIC_EXECUTABLE_FALLBACK", "1") == "1"
GENERIC_PROGRAM_MAX_LEN = int(os.environ.get("SLURM_REAL_PROGRAM_GENERIC_MAX_LEN", "80"))

STATE_MAP = {
    "R": "RUNNING",
    "RUNNING": "RUNNING",
    "CG": "COMPLETING",
    "COMPLETING": "COMPLETING",
}

WRAPPER_BASES = set([
    "sh", "bash", "dash", "zsh", "csh", "tcsh", "ksh", "fish",
    "env", "nohup", "timeout", "time", "setsid", "nice", "ionice",
    "slurm_script", "slurmstepd", "slurmd", "srun", "salloc", "sbatch", "scrun",
    "mpirun", "mpiexec", "mpiexec.hydra", "hydra_launcher", "hydra_pmi_proxy", "pmi_proxy",
    "orted", "orterun", "prterun", "prted", "jsrun", "ibrun", "aprun",
    "singularity", "apptainer", "docker", "podman", "enroot", "ch-run",
    "ssh", "sshd", "tmux", "screen",
])

UTILITY_BASES = set([
    "tee", "cat", "grep", "egrep", "fgrep", "awk", "sed", "cut", "sort", "uniq", "tr", "wc",
    "head", "tail", "xargs", "date", "sleep", "dirname", "basename", "realpath", "readlink",
    "cp", "mv", "rm", "mkdir", "rmdir", "mktemp", "ln", "touch", "chmod", "chown", "hostname",
    "ps", "pgrep", "pkill", "pstree", "which", "whereis", "ldd", "ldconfig",
    "tar", "gzip", "gunzip", "bgzip", "pigz", "zcat", "bzip2", "bunzip2", "xz", "unxz", "zip", "unzip",
    "modulecmd", "lmod", "lua", "tclsh",
])

IGNORE_BASES = WRAPPER_BASES | UTILITY_BASES

INTERPRETER_RE = re.compile(r"^(python([0-9]+(\.[0-9]+)?)?|pypy([0-9]+)?)$")
SLURMSTEPD_DYNAMIC_RE = re.compile(r"^slurmstepd[_-][0-9]+(?:_[0-9]+)?(?:\.[0-9]+)?$")
GAUSSIAN_LINK_RE = re.compile(r"^l[0-9]{3,4}(\.exe)?$")
MT3D_RE = re.compile(r"^mt3d([._-].*)?(\.exe)?$")
VASP_RE = re.compile(r"^vasp($|[._-].*)")
CP2K_RE = re.compile(r"^cp2k(\.(psmp|popt|ssmp|sopt|sdbg|dbg))?$")
LAMMPS_RE = re.compile(r"^(lmp|lmp_.*|lammps|lammps_.*)$")
OPENFOAM_RE = re.compile(r"^(simplefoam|pimplefoam|icofoam|interfoam|reactingfoam|rho.*foam|buoyant.*foam|chtmultiregionfoam|foam.*|openfoam.*)$")
FLUKA_RE = re.compile(r"^(fluka.*|rfluka|flukadpm3|flukahp)$")
NAMD_RE = re.compile(r"^(namd|namd2|namd3)(\..*)?$")
GROMACS_RE = re.compile(r"^(gmx|gmx_mpi|mdrun|mdrun_mpi|gromacs)(\..*)?$")
AMBER_RE = re.compile(r"^(pmemd|pmemd\.cuda|pmemd\.mpi|sander|sander\.mpi|amber)$")
VTM_RE = re.compile(r"^(encoderapp|decoderapp|parcat|streammergeapp|vtm([._-].*)?|encoder_lowdelay_vtm.*)$")
XPLOR_RE = re.compile(r"^(xplor|xplor-nih)([._-].*)?$")
OPENQMIN_RE = re.compile(r"^(openqmin|open-qmin)([._-].*)?$")
CADO_NFS_RE = re.compile(r"^(cado-nfs|cado-nfs\.py|las|las[_-].*|polyselect|polyselect[_-].*)$")
WRF_RE = re.compile(r"^(wrf\.exe|real\.exe|geogrid\.exe|ungrib\.exe|metgrid\.exe)$")
ANSYS_RE = re.compile(r"^(fluent|cfx5solve|ansys[0-9]*|ansysli_server)$")
COMSOL_RE = re.compile(r"^(comsol|comsolbatch)$")
ABAQUS_RE = re.compile(r"^(abaqus|standard|explicit|pre)$")
OPENMX_RE = re.compile(r"^(openmx|openmx_mpi)(\..*)?$")

# Site/local applications observed in production.
AMRVAC_RE = re.compile(r"^amrvac(?:[._-].*)?$")
ICON_RE = re.compile(r"^icon(?:\.exe)?$")
DQMC_RE = re.compile(r"^dqmc(?:[._-].*)?(?:\.x|\.exe|\.out)?$")
OPENCFD_RE = re.compile(r"^opencfd(?:[._-].*)?(?:\.out|\.exe)?$")
BISMARK_RE = re.compile(r"^(?:bismark|bismark_methylation_extractor|deduplicate_bismark|bam2nuc|coverage2cytosine)(?:\.pl)?$")
WOLFRAM_RE = re.compile(r"^(?:wolframkernel|mathkernel|mathematica)(?:\.bin|\.exe)?$")
DECONWOLF_RE = re.compile(r"^(?:deconwolf|deconwolf-cli)$")

QE_BASES = set([
    "pw.x", "ph.x", "cp.x", "pp.x", "dos.x", "bands.x", "projwfc.x", "matdyn.x", "q2r.x",
    "neb.x", "turbo_lanczos.x", "turbo_spectrum.x", "xspectra.x", "pwcond.x"
])

# Wannier90 family:
#   wannier90.x: main executable
#   postw90.x: post-processing executable
# Both should be aggregated under low-cardinality program="wannier90".
WANNIER90_RE = re.compile(r"^(wannier90|postw90)(\..*)?$")

BIO_BASES = {
    "blastn": "blast",
    "blastp": "blast",
    "blastx": "blast",
    "tblastn": "blast",
    "tblastx": "blast",
    "makeblastdb": "blast",
    "bwa": "bwa",
    "bwa-mem2": "bwa",
    "bowtie2": "bowtie2",
    "samtools": "samtools",
    "bcftools": "bcftools",
    "hisat2": "hisat2",
    "hisat2-align-s": "hisat2",
    "star": "star",
    "star-avx": "star",
    "cellranger": "cellranger",
    "minimap2": "minimap2",
    "fastqc": "fastqc",
    "multiqc": "multiqc",
    "fastp": "fastp",
    "seqkit": "seqkit",
    "cutadapt": "cutadapt",
    "trimmomatic": "trimmomatic",
    "trim_galore": "trim_galore",
    "trim-galore": "trim_galore",
    "kraken2": "kraken2",
    "bracken": "bracken",
    "metaphlan": "metaphlan",
    "humann": "humann",
    "humann3": "humann",
    "spades.py": "spades",
    "spades": "spades",
    "megahit": "megahit",
    "prodigal": "prodigal",
    "prokka": "prokka",
    "diamond": "diamond",

    # SRA Toolkit：prefetch/fasterq-dump 等是实际生信程序，不应落到 other。
    "prefetch": "prefetch",
    "fastq-dump": "fastq-dump",
    "fasterq-dump": "fasterq-dump",
    "sam-dump": "sam-dump",
    "vdb-config": "sra-tools",
    "vdb-validate": "sra-tools",

    # BBMap / BBTools：bbmap.sh 会启动 java align2.BBMap，不应显示成 java
    "bbmap": "bbmap",
    "bbmap.sh": "bbmap",
    "align2.bbmap": "bbmap",
    "bbduk.sh": "bbtools",
    "bbduk": "bbtools",
    "bbsplit.sh": "bbtools",
    "bbmerge.sh": "bbtools",
    "reformat.sh": "bbtools",
    "dedupe.sh": "bbtools",
    "clumpify.sh": "bbtools",
    "bbnorm.sh": "bbtools",

    # 常见 Java 生信包装器
    "gatk": "gatk",
    "gatk3": "gatk",
    "gatk4": "gatk",
    "picard": "picard",
}

EXACT_BASE_MAP = {
    # Quantum chemistry / materials
    "g16": "gaussian",
    "g09": "gaussian",
    "g03": "gaussian",
    "gaussian": "gaussian",
    "orca": "orca",
    "orca.bin": "orca",
    "nwchem": "nwchem",
    "qchem": "qchem",
    "qchem.exe": "qchem",
    "psi4": "psi4",
    "xtb": "xtb",
    "abacus": "abacus",
    "abacus.mpi": "abacus",
    "siesta": "siesta",
    "siesta.mpi": "siesta",

    # Wannier90 / postw90
    "wannier90": "wannier90",
    "wannier90.x": "wannier90",
    "postw90": "wannier90",
    "postw90.x": "wannier90",

    # Groundwater / geoscience
    "mt3d": "mt3d",
    "mt3dms": "mt3d",
    "mt3dusgs": "mt3d",
    "mt3d-usgs": "mt3d",
    "mf6": "modflow",
    "mf2005": "modflow",
    "mfnwt": "modflow",
    "modflow": "modflow",

    # MD / CFD
    "namd2": "namd",
    "namd3": "namd",
    "namd": "namd",
    "gmx": "gromacs",
    "gmx_mpi": "gromacs",
    "mdrun": "gromacs",
    "mdrun_mpi": "gromacs",
    "pmemd": "amber",
    "pmemd.cuda": "amber",
    "pmemd.mpi": "amber",
    "sander": "amber",
    "sander.mpi": "amber",

    # Video coding / structure biology / liquid crystal simulation
    "encoderapp": "vtm",
    "decoderapp": "vtm",
    "parcat": "vtm",
    "streammergeapp": "vtm",
    "xplor": "xplor",
    "xplor-nih": "xplor",
    "openqmin": "openqmin",
    "open-qmin": "openqmin",

    # Number theory / weather / CAE / additional materials apps
    "cado-nfs": "cado-nfs",
    "cado-nfs.py": "cado-nfs",
    "las": "cado-nfs",
    "polyselect": "cado-nfs",
    "wrf.exe": "wrf",
    "real.exe": "wrf",
    "geogrid.exe": "wrf",
    "ungrib.exe": "wrf",
    "metgrid.exe": "wrf",
    "fluent": "ansys",
    "cfx5solve": "ansys",
    "comsol": "comsol",
    "comsolbatch": "comsol",
    "abaqus": "abaqus",
    "openmx": "openmx",
    "openmx_mpi": "openmx",

    # Common runtimes / interpreters
    "matlab": "matlab",
    "matlab_helper": "matlab",
    "julia": "julia",
    "r": "r",
    "rscript": "r",
    "java": "java",
    "python": "python",
    "python2": "python",
    "python3": "python",
    "python3.6": "python",
    "python3.7": "python",
    "python3.8": "python",
    "python3.9": "python",
    "python3.10": "python",
    "python3.11": "python",
    "python3.12": "python",
    "pypy": "python",
    "pypy3": "python",

    # AI / data tools
    "relion_refine_mpi": "relion",
    "relion_refine": "relion",
    "relion": "relion",
    "alphafold": "alphafold",
    "colabfold_batch": "colabfold",
    "colabfold": "colabfold",

    # AI coding assistant / CLI tools
    "codex": "codex",

    # Local/site scientific applications observed on hanhai22
    # scatt_gpu.exe: Gaussian Splatting / 3DGS related workload
    "scatt_gpu.exe": "gaussian_splatting",
    "scatt_gpu": "gaussian_splatting",
    "scatt.gpu": "gaussian_splatting",
    "gsplat": "gaussian_splatting",
    "splatfacto": "gaussian_splatting",

    # HAlign-G / HAlign-G2 genome alignment; mynuc1 is worker process spawned by halign-g2.
    "halign": "halign",
    "halign-g1": "halign",
    "halign-g2": "halign",
    "halign_g1": "halign",
    "halign_g2": "halign",
    "mynuc1": "halign",

    # CORSAIR hybrid simulation executable
    "corsair_rhybrid": "corsair",
    "corsair": "corsair",

    # Additional site applications observed in real jobs
    "amrvac": "amrvac",
    "icon": "icon",
    "icon.exe": "icon",
    "dqmc": "dqmc",
    "opencfd": "opencfd",
    "deconwolf": "deconwolf",
    "deconwolf-cli": "deconwolf",
    "wolframkernel": "mathematica",
    "mathkernel": "mathematica",
    "mathematica": "mathematica",
    "bismark": "bismark",
    "bismark_methylation_extractor": "bismark",
    "deduplicate_bismark": "bismark",
    "bam2nuc": "bismark",
    "coverage2cytosine": "bismark",

    # Additional runtimes. Specific applications still win through argv/path rules.
    "perl": "perl",
    "perl5": "perl",
    "ruby": "ruby",
    "node": "node",
    "nodejs": "node",
    "ipython": "python",
    "ipython3": "python",
}

EXACT_BASE_MAP.update(BIO_BASES)

DOMAIN_PROGRAMS = set([
    "gaussian", "vasp", "qe", "wannier90", "cp2k", "abacus", "siesta", "orca", "nwchem", "qchem", "psi4", "xtb",
    "lammps", "gromacs", "amber", "namd", "openfoam", "fluka", "mt3d", "modflow",
    "blast", "bwa", "bowtie2", "samtools", "bcftools", "hisat2", "star", "cellranger",
    "minimap2", "fastqc", "multiqc", "fastp", "seqkit", "cutadapt", "trimmomatic", "trim_galore",
    "kraken2", "bracken", "metaphlan", "humann", "spades", "megahit", "prodigal", "prokka", "diamond",
    "prefetch", "fastq-dump", "fasterq-dump", "sam-dump", "sra-tools",
    "bbmap", "bbtools", "gatk", "picard",
    "vtm", "xplor", "openqmin",
    "relion", "alphafold", "colabfold",
    "codex",
    "cado-nfs", "wrf", "ansys", "comsol", "abaqus", "openmx",
    "gaussian_splatting", "corsair", "hamers", "halign",
    "deconwolf", "opencfd", "amrvac", "icon", "dqmc", "bismark", "mathematica",
])

INTERPRETER_PROGRAMS = set(["python", "r", "julia", "matlab", "java", "perl", "ruby", "node"])
RUNTIME_WRAPPER_BASES = set([
    "python", "python2", "python3", "pypy", "pypy3", "perl", "perl5",
    "ruby", "java", "node", "nodejs", "r", "rscript", "julia",
])


def run_cmd(cmd, timeout=CMD_TIMEOUT):
    try:
        p = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True
        )
        out, err = p.communicate(timeout=timeout)
        return p.returncode, out, err
    except subprocess.TimeoutExpired:
        try:
            p.kill()
        except Exception:
            pass
        return 124, "", "timeout"
    except Exception as e:
        return 127, "", str(e)


def short_hostname():
    return socket.gethostname().split(".")[0]


def sanitize_label_value(v, max_len=200):
    if v is None:
        return ""
    s = str(v).strip()
    if len(s) > max_len:
        s = s[:max_len]
    return s


def get_cluster_name():
    for k in ("CLUSTER", "SLURM_CLUSTER_NAME"):
        v = os.environ.get(k)
        if v:
            return sanitize_label_value(v, 120)

    hn = socket.gethostname()
    m = re.search(r"(hanhai[0-9]+)", hn, re.I)
    if m:
        return m.group(1).lower()

    rc, out, _ = run_cmd([SCONTROL_BIN, "show", "config"], timeout=5)
    if rc == 0:
        m = re.search(r"^\s*ClusterName\s*=\s*(\S+)", out, re.M)
        if m:
            return sanitize_label_value(m.group(1), 120)

    return os.environ.get("CLUSTER_FALLBACK", "unknown")


def prom_escape(v):
    s = str(v)
    return s.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def emit_metric(lines, name, labels, value):
    label_s = ",".join(
        '%s="%s"' % (k, prom_escape(v))
        for k, v in sorted(labels.items())
    )
    lines.append('%s{%s} %s' % (name, label_s, value))


def help_type(lines, name, help_text, typ="gauge"):
    lines.append("# HELP %s %s" % (name, help_text))
    lines.append("# TYPE %s %s" % (name, typ))


def normalize_state(st):
    return STATE_MAP.get(str(st).strip().upper(), str(st).strip().upper())


def clean_jobid(jobid):
    s = str(jobid).strip()
    s = s.split(".")[0]
    m = re.match(r"^([0-9]+(?:_[0-9]+)?)", s)
    return m.group(1) if m else s


def jobid_base(jobid):
    return str(jobid).split("_")[0].split(".")[0]


def get_squeue_jobs(node):
    fmt = "%i|%u|%T|%j|%N"
    cmd = [SQUEUE_BIN, "-h", "-w", node, "-t", ",".join(ACTIVE_STATES), "-o", fmt]
    rc, out, err = run_cmd(cmd)

    jobs = {}
    bad = 0

    if rc != 0:
        raise RuntimeError("squeue failed rc=%s err=%s" % (rc, err.strip()))

    for raw in out.splitlines():
        line = raw.strip()
        if not line:
            continue

        parts = line.split("|", 4)
        if len(parts) != 5:
            bad += 1
            continue

        jid, user, state, jobname, nodelist = [x.strip() for x in parts]
        jid = clean_jobid(jid)

        if not re.match(r"^[0-9]+(?:_[0-9]+)?$", jid):
            bad += 1
            continue

        real_jobname = sanitize_label_value(jobname, 160)

        if EXPORT_REAL_JOBNAME:
            out_jobname = real_jobname
        else:
            out_jobname = "job_name"

        jobs[jid] = {
            "jobid": jid,
            "user": sanitize_label_value(user, 80),
            "state": normalize_state(state),
            "jobname": out_jobname,
            "real_jobname": real_jobname,
            "nodelist": sanitize_label_value(nodelist, 200),
        }

    return jobs, bad


def read_bytes(path, max_bytes=1024 * 1024):
    try:
        with open(path, "rb") as f:
            return f.read(max_bytes)
    except Exception:
        return b""


def read_text(path, max_bytes=1024 * 1024):
    data = read_bytes(path, max_bytes)
    if not data:
        return ""
    return data.decode("utf-8", "replace")


def parse_env_blob(data):
    env = {}

    if not data:
        return env

    if isinstance(data, str):
        data = data.encode("utf-8", "replace")

    if b"\0" in data:
        parts = data.split(b"\0")
    else:
        parts = data.splitlines()

    for item in parts:
        if not item or b"=" not in item:
            continue

        k, v = item.split(b"=", 1)
        key = k.decode("utf-8", "replace").strip()
        val = v.decode("utf-8", "replace").strip()

        if key:
            env[key] = val

    return env


def read_proc_env(pid):
    data = read_bytes("/proc/%s/environ" % pid, 1024 * 1024)
    return parse_env_blob(data)


def read_spool_env(local_jobid):
    path = "/var/spool/slurmd/job%s/environment" % local_jobid
    return parse_env_blob(read_bytes(path, 1024 * 1024))


def env_to_jobid_candidates(env):
    ids = []

    array_job = env.get("SLURM_ARRAY_JOB_ID", "").strip()
    array_task = env.get("SLURM_ARRAY_TASK_ID", "").strip()

    # 数组作业最关键：911889 + 3 => 911889_3
    if re.match(r"^[0-9]+$", array_job) and re.match(r"^[0-9]+$", array_task):
        ids.append("%s_%s" % (array_job, array_task))

    for k in ("SLURM_JOB_ID", "SLURM_JOBID", "SLURM_ARRAY_JOB_ID"):
        v = env.get(k, "").strip()
        if re.match(r"^[0-9]+(?:_[0-9]+)?$", v):
            ids.append(clean_jobid(v))

    out = []
    seen = set()
    for x in ids:
        if x not in seen:
            out.append(x)
            seen.add(x)

    return out


def read_cmdline(pid):
    try:
        with open("/proc/%s/cmdline" % pid, "rb") as f:
            data = f.read(1024 * 1024)

        if not data:
            return []

        return [x.decode("utf-8", "replace") for x in data.split(b"\0") if x]
    except Exception:
        return []


def parse_status(pid):
    text = read_text("/proc/%s/status" % pid, 65536)
    uid = None
    ppid = 0
    comm = ""

    for line in text.splitlines():
        if line.startswith("Name:"):
            comm = line.split(":", 1)[1].strip()
        elif line.startswith("Uid:"):
            try:
                uid = int(line.split()[1])
            except Exception:
                uid = None
        elif line.startswith("PPid:"):
            try:
                ppid = int(line.split()[1])
            except Exception:
                ppid = 0

    return uid, ppid, comm


def uid_to_user(uid):
    if uid is None:
        return ""
    try:
        return pwd.getpwuid(uid).pw_name
    except Exception:
        return str(uid)


def read_exe_path(pid):
    """Return the full executable path; full path is essential for generic names such as dw/main."""
    try:
        return os.readlink("/proc/%s/exe" % pid)
    except Exception:
        return ""


def read_exe_base(pid):
    exe = read_exe_path(pid)
    return os.path.basename(exe) if exe else ""


def read_cwd_path(pid):
    try:
        return os.readlink("/proc/%s/cwd" % pid)
    except Exception:
        return ""


def unique_preserve_order(items):
    out = []
    seen = set()

    for x in items:
        if not x:
            continue
        x = clean_jobid(x)
        if x and x not in seen:
            out.append(x)
            seen.add(x)

    return out


def parse_jobids_from_text(text):
    """
    从 cgroup、argv、comm 等文本里尽量提取 Slurm jobid。
    兼容几类常见形态：
      /job_914224/step_0
      /var/spool/slurmd/job914224/slurm_script
      slurmstepd_914224.0
      JobId=914224 / jobid=914224
    """
    if not text:
        return []

    ids = []
    s = str(text)

    patterns = [
        r"(?:^|[/\s])job_([0-9]+(?:_[0-9]+)?)(?=$|[/\s.:])",
        r"/var/spool/slurmd/job([0-9]+)/",
        r"\bslurmstepd[_-]([0-9]+(?:_[0-9]+)?)(?:\.[0-9]+)?\b",
        r"\b[Jj]ob[Ii]d[=:]([0-9]+(?:_[0-9]+)?)\b",
    ]

    for pat in patterns:
        for m in re.finditer(pat, s):
            ids.append(m.group(1))

    return unique_preserve_order(ids)


def parse_cgroup_jobids(pid):
    return parse_jobids_from_text(read_text("/proc/%s/cgroup" % pid, 256 * 1024))


def parse_spool_jobids_from_argv(argv):
    return parse_jobids_from_text(" ".join(str(x) for x in (argv or [])))


def make_exact_base_maps(sq_jobs):
    exact = set(sq_jobs.keys())
    base_map = defaultdict(list)
    user_jobs = defaultdict(list)

    for jid, info in sq_jobs.items():
        base_map[jobid_base(jid)].append(jid)
        user_jobs[info["user"]].append(jid)

    return exact, base_map, user_jobs


def basic_match_jobid(candidate, exact, base_map):
    c = clean_jobid(candidate)

    if c in exact:
        return c

    b = jobid_base(c)
    arr = base_map.get(b, [])

    # 每个节点上数组作业通常只有一个元素，例如 gnode03 上只有 911889_3。
    # 如果候选只有 911889，且本节点 squeue 只有 911889_3，则可以唯一映射。
    if len(arr) == 1:
        return arr[0]

    return None


def build_local_jobid_map(sq_jobs, exact, base_map):
    """
    解决这个问题：
      squeue 显示 911889_3
      /proc/cgroup 或 slurm_script 路径显示 job912010
    通过 /var/spool/slurmd/job912010/environment 里的
      SLURM_ARRAY_JOB_ID=911889
      SLURM_ARRAY_TASK_ID=3
    反查为 911889_3。
    """
    local_map = {}

    for d in glob.glob("/var/spool/slurmd/job[0-9]*"):
        m = re.search(r"/job([0-9]+)$", d)
        if not m:
            continue

        local_id = m.group(1)
        env = parse_env_blob(read_bytes(os.path.join(d, "environment"), 1024 * 1024))
        cands = env_to_jobid_candidates(env)

        for c in cands:
            matched = basic_match_jobid(c, exact, base_map)
            if matched:
                local_map[local_id] = matched
                break

    return local_map


def build_job_matcher(sq_jobs):
    exact, base_map, user_jobs = make_exact_base_maps(sq_jobs)
    local_map = build_local_jobid_map(sq_jobs, exact, base_map)

    def match(candidate):
        c = clean_jobid(candidate)

        if c in local_map:
            return local_map[c]

        return basic_match_jobid(c, exact, base_map)

    return match, user_jobs, local_map


def scan_procs(match_jobid):
    procs = {}
    extra_jobids = set()

    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue

        pid = int(name)
        uid, ppid, comm = parse_status(pid)
        user = uid_to_user(uid)
        argv = read_cmdline(pid)
        exe_path = read_exe_path(pid)
        exe_base = os.path.basename(exe_path) if exe_path else ""
        cwd_path = read_cwd_path(pid)
        env = read_proc_env(pid)

        ids = []
        ids.extend(parse_cgroup_jobids(pid))
        ids.extend(env_to_jobid_candidates(env))
        ids.extend(parse_spool_jobids_from_argv(argv))
        ids.extend(parse_jobids_from_text(" ".join([comm, exe_base] + [str(x) for x in argv])))
        ids = unique_preserve_order(ids)

        assigned = None
        raw_ids = []

        for x in ids:
            if not x:
                continue

            raw_ids.append(x)
            m = match_jobid(x)

            if m:
                assigned = m
                break
            else:
                extra_jobids.add(clean_jobid(x))

        procs[pid] = {
            "pid": pid,
            "ppid": ppid,
            "uid": uid,
            "user": user,
            "comm": comm,
            "argv": argv,
            "exe_path": exe_path,
            "exe_base": exe_base,
            "cwd_path": cwd_path,
            "env": env,
            "assigned_jobid": assigned,
            "raw_jobids": raw_ids,
        }

    return procs, extra_jobids


def base_name(x):
    if not x:
        return ""

    s = str(x).strip().strip('"').strip("'")
    if not s:
        return ""

    s = os.path.basename(s)
    s = re.sub(r"\s+\(deleted\)$", "", s).strip()
    # Login shells may appear as "-bash"; normalize them back to "bash".
    s = s.lstrip("-")
    return s.lower()


def canonical_from_base(base):
    b = base_name(base)

    if not b:
        return None, 0

    # 有些 ps/comm 会显示成 slurmstepd_914224.0；这是 Slurm 包装进程，
    # 不能把它当成真实程序，也不能让它压过 python/R/java。
    if SLURMSTEPD_DYNAMIC_RE.match(b):
        return None, 0

    if b in IGNORE_BASES:
        return None, 0

    if b in QE_BASES:
        return "qe", 100

    if WANNIER90_RE.match(b):
        return "wannier90", 100

    if GAUSSIAN_LINK_RE.match(b):
        return "gaussian", 100

    if MT3D_RE.match(b):
        return "mt3d", 100

    if VASP_RE.match(b):
        return "vasp", 100

    if CP2K_RE.match(b):
        return "cp2k", 100

    if LAMMPS_RE.match(b):
        return "lammps", 100

    if OPENFOAM_RE.match(b):
        return "openfoam", 100

    if FLUKA_RE.match(b):
        return "fluka", 100

    if NAMD_RE.match(b):
        return "namd", 100

    if GROMACS_RE.match(b):
        return "gromacs", 100

    if AMBER_RE.match(b):
        return "amber", 100

    if VTM_RE.match(b):
        return "vtm", 100

    if XPLOR_RE.match(b):
        return "xplor", 100

    if OPENQMIN_RE.match(b):
        return "openqmin", 100

    if CADO_NFS_RE.match(b):
        return "cado-nfs", 100

    if WRF_RE.match(b):
        return "wrf", 100

    if ANSYS_RE.match(b):
        return "ansys", 100

    if COMSOL_RE.match(b):
        return "comsol", 100

    if ABAQUS_RE.match(b):
        return "abaqus", 100

    if OPENMX_RE.match(b):
        return "openmx", 100

    if AMRVAC_RE.match(b):
        return "amrvac", 110

    if ICON_RE.match(b):
        return "icon", 110

    if DQMC_RE.match(b):
        return "dqmc", 110

    if OPENCFD_RE.match(b):
        return "opencfd", 110

    if BISMARK_RE.match(b):
        return "bismark", 110

    if WOLFRAM_RE.match(b):
        return "mathematica", 110

    if DECONWOLF_RE.match(b):
        return "deconwolf", 110

    if b in EXACT_BASE_MAP:
        prog = EXACT_BASE_MAP[b]

        if prog in DOMAIN_PROGRAMS:
            return prog, 100

        if prog in INTERPRETER_PROGRAMS:
            return prog, 60

        return prog, 80

    if INTERPRETER_RE.match(b):
        return "python", 60

    return None, 0


def canonical_from_argv(argv):
    """
    识别通过解释器/Java 启动的真实应用。
    重点修复：bbmap.sh -> java align2.BBMap 不能显示成 java，而要显示 bbmap。
    这里只返回低基数 program，不返回脚本名/样本名/输入文件名，避免 Grafana 炸图。
    """
    if not argv:
        return None, 0

    joined = " ".join(str(x) for x in argv).lower()
    bases = [base_name(x) for x in argv]

    # classify_proc supplies: full_exe_path + original argv. For a normal process
    # the first two basenames are therefore duplicates; for script/metadata input
    # argv[0] is simply the first item. Only wrappers/interpreters are allowed to
    # expose later tokens as executable candidates. Utilities such as `cat icon`
    # must not be mistaken for the ICON application.
    driver = bases[0] if bases else ""
    if driver in WRAPPER_BASES or driver in RUNTIME_WRAPPER_BASES or INTERPRETER_RE.match(driver):
        exec_bases = bases
    else:
        exec_bases = bases[:1]

    primary_bases = bases[:2]

    # Deconwolf often runs a deliberately short binary named "dw".
    # Only map dw when the executable path identifies the deconwolf installation.
    if ("/deconwolf/" in joined or "/builddir/dw" in joined) and any(
        b in ("dw", "deconwolf", "deconwolf-cli") for b in primary_bases
    ):
        return "deconwolf", 140

    # OpenCFD site build, for example ./opencfd-sc3.1.out.
    if any(OPENCFD_RE.match(b) for b in exec_bases):
        return "opencfd", 135

    # MPI-AMRVAC and ICON weather/climate model.
    if any(AMRVAC_RE.match(b) for b in exec_bases):
        return "amrvac", 135
    if any(ICON_RE.match(b) for b in exec_bases):
        return "icon", 130

    # DQMC builds may use versioned names, or a generic main binary inside a dqmc tree.
    if any(DQMC_RE.match(b) for b in exec_bases):
        return "dqmc", 130
    if "/dqmc/" in joined and any(b in ("main", "a.out") for b in primary_bases):
        return "dqmc", 128

    # Bismark is commonly launched as: perl /path/to/bismark ...
    if any(BISMARK_RE.match(b) for b in exec_bases) or (
        "/bismark/" in joined and any(b.startswith("bismark") for b in exec_bases)
    ):
        return "bismark", 135

    # Mathematica kernel processes should not fall through as generic helper names.
    if any(WOLFRAM_RE.match(b) for b in exec_bases):
        return "mathematica", 135
    if bases and (("/mathematica/" in str(argv[0]).lower()) or ("/wolfram/" in str(argv[0]).lower())):
        return "mathematica", 132

    # HAMeRS: many builds execute a generic binary named "main".
    # Detect by path instead of mapping every "main" process to HAMeRS.
    if "/hamers/" in joined or "hamers/build-" in joined or "/hamers/hamers/" in joined:
        return "hamers", 130

    # Wannier90 family.
    # Example:
    #   /path/wannier90-2.1.0/postw90.x wannier90
    # The executable is postw90.x, but Grafana should show program="wannier90".
    if (
        any(b in ("wannier90", "wannier90.x", "postw90", "postw90.x") for b in bases)
        or "/wannier90" in joined
        or "wannier90-" in joined
    ):
        return "wannier90", 125

    # Gaussian Splatting / 3DGS related site executables.
    if any(b in ("scatt_gpu.exe", "scatt_gpu", "scatt.gpu", "gsplat", "splatfacto") for b in bases):
        return "gaussian_splatting", 125
    if "gaussian_splat" in joined or "diff_gaussian_rasterization" in joined or "/3dgs" in joined:
        return "gaussian_splatting", 120

    # HAlign-G / HAlign-G2 genome alignment.
    # mynuc1 is a worker spawned by halign-g2, so keep them under one low-cardinality program.
    if any(b in ("halign", "halign-g1", "halign-g2", "halign_g1", "halign_g2", "mynuc1") for b in bases) or "/halign" in joined:
        return "halign", 125

    # CORSAIR hybrid simulation executable.
    if any(b in ("corsair_rhybrid", "corsair") for b in bases) or "/corsair/" in joined:
        return "corsair", 125

    # OpenAI Codex CLI：node .../bin/codex 或 @openai/codex/.../codex。
    # node 只是运行时，真实软件应显示 codex。
    if any(b == "codex" for b in bases) or "@openai/codex" in joined:
        return "codex", 120

    # Trim Galore：常见命令为 perl /path/to/trim_galore ...，
    # perl 只是解释器，igzip/pigz 只是压缩辅助进程，真实软件应显示 trim_galore。
    if any(b in ("trim_galore", "trim-galore") for b in bases) or re.search(r"(?:^|[/\s])trim[_-]galore(?:$|[\s])", joined):
        return "trim_galore", 120

    # openQmin / open-Qmin：液晶模拟程序，二进制常见为 openQmin
    if any(b in ("openqmin", "open-qmin") for b in bases) or "open-qmin" in joined:
        return "openqmin", 120

    # Xplor-NIH：常见路径含 xplor-nih，实际二进制为 xplor
    if any(b in ("xplor", "xplor-nih") for b in bases) or "xplor-nih" in joined:
        return "xplor", 120

    # VTM / VVC test model：EncoderApp/DecoderApp 以及 cfg-vtm/encoder_lowdelay_vtm 配置
    if any(b in ("encoderapp", "decoderapp", "parcat", "streammergeapp") for b in bases):
        return "vtm", 120
    if "cfg-vtm" in joined or "encoder_lowdelay_vtm" in joined:
        return "vtm", 115

    # SRA Toolkit：例如 prefetch --max-size 100G SRRxxxx -O ./
    # 这些进程常见 CPU 不高，但它们是实际执行程序，不能被归为 other。
    if any(b in ("prefetch", "fastq-dump", "fasterq-dump", "sam-dump") for b in bases):
        for b in bases:
            if b in ("prefetch", "fastq-dump", "fasterq-dump", "sam-dump"):
                return b, 120
    if any(b in ("vdb-config", "vdb-validate") for b in bases):
        return "sra-tools", 110

    # BBMap / BBTools
    # 典型命令：bbmap.sh ... -> java -cp .../bbmap-39.01-1/current/ align2.BBMap
    if any(b in ("bbmap", "bbmap.sh", "align2.bbmap") for b in bases):
        return "bbmap", 120
    if "align2.bbmap" in joined:
        return "bbmap", 120
    if re.search(r"/bbmap-[0-9][^\s]*/current/", joined) and re.search(r"\balign2\.bbmap\b", joined):
        return "bbmap", 120

    # 其他 BBTools 统一成 bbtools，避免按每个小工具炸开
    if any(b in ("bbduk.sh", "bbduk", "bbsplit.sh", "bbmerge.sh", "reformat.sh", "dedupe.sh", "clumpify.sh", "bbnorm.sh") for b in bases):
        return "bbtools", 110
    if re.search(r"/bbmap-[0-9][^\s]*/current/", joined):
        return "bbtools", 105

    # Java 生信工具：避免只显示 java
    if "genomeanalysistk.jar" in joined or re.search(r"\bgatk-package-[^\s]*\.jar\b", joined):
        return "gatk", 110
    if "picard.jar" in joined or "picard" in joined and ".jar" in joined:
        return "picard", 110
    if "trimmomatic" in joined and ".jar" in joined:
        return "trimmomatic", 110

    # CADO-NFS / WRF / 工程软件等常见脚本包装
    if "cado-nfs" in joined or any(b in ("las", "polyselect") or b.startswith("las_") or b.startswith("las-") for b in bases):
        return "cado-nfs", 120

    if any(b in ("wrf.exe", "real.exe", "geogrid.exe", "ungrib.exe", "metgrid.exe") for b in bases):
        return "wrf", 120

    if any(b in ("fluent", "cfx5solve") or b.startswith("ansys") for b in bases):
        return "ansys", 120

    if any(b in ("comsol", "comsolbatch") for b in bases):
        return "comsol", 120

    if any(b in ("abaqus", "standard", "explicit") for b in bases):
        return "abaqus", 120

    if any(b in ("openmx", "openmx_mpi") for b in bases):
        return "openmx", 120

    # torchrun / accelerate / deepspeed 这类通常真实负载仍是 python，
    # 不把训练脚本名放到 program，避免高基数。
    if any(b in ("torchrun", "deepspeed", "accelerate") for b in bases):
        return "python", 90

    # Python -m 常见 AI/分布式框架仍归为 python，避免 module 名称高基数。
    return None, 0


GENERIC_PROGRAM_DENY = set([
    "main", "a.out", "run", "runner", "worker", "server", "client", "launcher",
    "test", "example", "demo", "unknown", "none",
])
GENERIC_SCRIPT_EXTENSIONS = (".sh", ".bash", ".csh", ".tcsh", ".zsh", ".py", ".pyc", ".r", ".pl", ".rb")


def normalize_generic_program_name(value):
    """
    Convert a verified executable basename into a stable low-cardinality label.
    This intentionally does not inspect arbitrary argv arguments or input files.
    """
    b = base_name(value)
    if not b:
        return ""

    b = re.sub(r"\s+\(deleted\)$", "", b).strip()
    if not b or b in IGNORE_BASES or b in GENERIC_PROGRAM_DENY:
        return ""
    if SLURMSTEPD_DYNAMIC_RE.match(b):
        return ""
    if b.endswith(GENERIC_SCRIPT_EXTENSIONS):
        return ""
    if b.startswith("[") and b.endswith("]"):
        return ""
    if re.match(r"^[0-9._-]+$", b):
        return ""

    # Preserve meaningful internal separators while removing executable suffix noise.
    b = re.sub(r"\.(?:exe|bin|out)$", "", b)
    b = re.sub(r"[^a-z0-9._+-]+", "_", b).strip("._-+")
    if len(b) < 2:
        return ""
    return sanitize_label_value(b, GENERIC_PROGRAM_MAX_LEN)


def generic_program_from_proc(proc):
    if not GENERIC_EXECUTABLE_FALLBACK:
        return None, 0

    # /proc/<pid>/exe is the authoritative executable. It cannot be an input file.
    exe_base = proc.get("exe_base") or ""
    prog = normalize_generic_program_name(exe_base)
    if prog:
        return prog, 35

    # Permission/race fallback: use argv[0] only when it looks executable, not a script.
    argv = proc.get("argv") or []
    if argv:
        a0 = str(argv[0])
        if "/" in a0 or a0.startswith("."):
            prog = normalize_generic_program_name(a0)
            if prog:
                return prog, 30

    return None, 0


def extract_script_info(argv, program):
    """
    脚本信息只用于 slurm_real_program_local_job_script_info，默认关闭。
    不把脚本名放进 program 标签，避免 Grafana 高基数。
    """
    if not argv:
        return ""

    prog0, _ = canonical_from_base(argv[0])

    # python3 -u xxx.py / python -m module
    if prog0 == "python":
        i = 1
        while i < len(argv):
            a = argv[i]
            if a in ("-u", "-B", "-O", "-OO", "-s", "-S", "-E", "-i", "-q"):
                i += 1
                continue
            if a == "-m":
                if i + 1 < len(argv):
                    return "module:%s" % sanitize_label_value(argv[i + 1], 120)
                return "module"
            if a == "-c":
                return "python:-c"
            if a.startswith("-"):
                i += 1
                continue
            b = os.path.basename(a)
            if b.endswith(".py"):
                return sanitize_label_value(b, 160)
            if b and b not in IGNORE_BASES:
                return sanitize_label_value(b, 160)
            i += 1
        return ""

    # R --file=main.R 或 Rscript main.R
    if prog0 == "r" or program == "r":
        for i, a in enumerate(argv[1:], start=1):
            if a.startswith("--file="):
                return sanitize_label_value(os.path.basename(a.split("=", 1)[1]), 160)
            if a == "--file" and i + 1 < len(argv):
                return sanitize_label_value(os.path.basename(argv[i + 1]), 160)
            b = os.path.basename(a)
            if b.endswith(('.R', '.r')):
                return sanitize_label_value(b, 160)
        return ""

    return ""


def classify_proc(proc):
    argv = proc.get("argv") or []
    bases_to_check = []

    # Keep full executable/cwd paths in the context. This is what distinguishes
    # /deconwolf/builddir/dw from an unrelated binary also named dw.
    context_words = []
    if proc.get("exe_path"):
        context_words.append(proc.get("exe_path"))
    context_words.extend(argv)
    if proc.get("cwd_path"):
        context_words.append(proc.get("cwd_path"))

    env = proc.get("env") or {}
    for key in ("PWD", "SLURM_SUBMIT_DIR", "CONDA_PREFIX", "EBROOTDECONWOLF", "EBROOTMATHEMATICA"):
        value = env.get(key)
        if value:
            context_words.append(value)

    # First recognize the complete command/path context, e.g. perl .../bismark
    # or /deconwolf/builddir/dw.
    best = canonical_from_argv(context_words)

    if proc.get("exe_base"):
        bases_to_check.append(proc.get("exe_base"))

    if argv:
        bases_to_check.append(argv[0])

    if proc.get("comm"):
        bases_to_check.append(proc.get("comm"))

    for b in bases_to_check:
        prog, prio = canonical_from_base(b)
        if prio > best[1]:
            best = (prog, prio)

    # Only wrappers/interpreters are allowed to expose later argv tokens as a
    # potential executable. A utility command such as `cat icon` must not be
    # classified as the ICON application merely because an input file is named icon.
    argv0 = base_name(argv[0]) if argv else ""
    if argv0 in WRAPPER_BASES or argv0 in RUNTIME_WRAPPER_BASES or INTERPRETER_RE.match(argv0):
        for a in argv[1:]:
            prog, prio = canonical_from_base(a)
            if prog in DOMAIN_PROGRAMS and prio >= best[1]:
                best = (prog, prio)

    # Finally, for an otherwise unknown compiled executable, keep its actual
    # executable name instead of "other". This does not inspect arbitrary args.
    if not best[0]:
        best = generic_program_from_proc(proc)

    return best


def is_relevant_user_proc(proc):
    b0 = ""

    if proc.get("argv"):
        b0 = base_name(proc["argv"][0])

    candidates = [
        b0,
        base_name(proc.get("exe_base", "")),
        base_name(proc.get("comm", "")),
    ]

    if any(c and c not in IGNORE_BASES for c in candidates):
        return True

    prog, _ = classify_proc(proc)
    return bool(prog)


def propagate_jobids_by_parent(procs, sq_jobs):
    """父进程已挂到 job 时，把同用户子进程补挂上。"""
    changed = True
    rounds = 0

    while changed and rounds < 12:
        changed = False
        rounds += 1

        for p in list(procs.values()):
            if p.get("assigned_jobid"):
                continue

            parent = procs.get(p.get("ppid"))
            if not parent:
                continue

            jid = parent.get("assigned_jobid")
            if not jid or jid not in sq_jobs:
                continue

            if p.get("user") == sq_jobs[jid]["user"]:
                p["assigned_jobid"] = jid
                changed = True


def proc_has_real_program(proc):
    prog, _ = classify_proc(proc)
    return bool(prog)


def attach_fallback_processes(procs, sq_jobs, user_jobs):
    """
    cgroup/env/spool 都挂不上时，做保守补挂：
      1. 如果用户在本节点只有一个 R/CG 作业，把该用户相关进程挂到这个作业；
      2. 父进程已挂到 job 时，把同用户子进程补挂上；
      3. 如果用户有多个作业，但只有一个作业仍没有真实程序候选，
         且该用户存在未挂上的明确程序进程，例如 python/R/java，
         则只把这些进程补挂到这个唯一未知作业。
    这样能修复 python test_xxx.py 被输出成 other 的情况，同时不把脚本名写入 program 标签。
    """
    # 第一轮：用户只有一个作业时，直接补挂相关进程。
    for p in procs.values():
        if p.get("assigned_jobid"):
            continue

        user = p.get("user")
        if not user:
            continue

        arr = user_jobs.get(user, [])

        if len(arr) == 1 and is_relevant_user_proc(p):
            p["assigned_jobid"] = arr[0]

    # 第二轮：从已识别的 slurm_script/bash/srun 父进程向下传播到 python 等子进程。
    propagate_jobids_by_parent(procs, sq_jobs)

    if not USER_UNKNOWN_JOB_PROC_FALLBACK:
        return

    # 第三轮：多作业用户的保守兜底。
    job_to_procs = defaultdict(list)
    for p in procs.values():
        jid = p.get("assigned_jobid")
        if jid in sq_jobs:
            job_to_procs[jid].append(p)

    unknown_jobs_by_user = defaultdict(list)
    for jid, info in sq_jobs.items():
        plist = job_to_procs.get(jid, [])
        if not any(proc_has_real_program(p) for p in plist):
            unknown_jobs_by_user[info["user"]].append(jid)

    unassigned_program_procs_by_user = defaultdict(list)
    for p in procs.values():
        if p.get("assigned_jobid"):
            continue
        user = p.get("user")
        if not user:
            continue
        if not is_relevant_user_proc(p):
            continue
        if proc_has_real_program(p):
            unassigned_program_procs_by_user[user].append(p)

    for user, jids in unknown_jobs_by_user.items():
        arr = unassigned_program_procs_by_user.get(user, [])
        if len(jids) == 1 and arr:
            target = jids[0]
            for p in arr:
                p["assigned_jobid"] = target

    propagate_jobids_by_parent(procs, sq_jobs)



def parse_scontrol_oneline(out):
    """
    解析 `scontrol -o show job` 的 Key=Value 输出。
    Value 可能包含空格，所以不能简单 split；这里用下一个 Key= 的位置切分。
    """
    if not out:
        return {}

    line = out.strip().splitlines()[0].strip()
    if not line:
        return {}

    matches = list(re.finditer(r'(?<!\S)([A-Za-z][A-Za-z0-9_]*?)=', line))
    data = {}

    for i, m in enumerate(matches):
        key = m.group(1)
        start = m.end()
        end = matches[i + 1].start() if i + 1 < len(matches) else len(line)
        data[key] = line[start:end].strip()

    return data


def get_scontrol_job_details(sq_jobs):
    """
    读取 Slurm 的作业元数据。
    作用：
      1. 进程识别不到时，从 Command/SubmitLine/Name 等字段兜底；
      2. 空闲分配节点没有本地进程时，至少可以从提交脚本判断程序，避免 other。
    """
    details = {}

    if not SCONTROL_JOB_FALLBACK:
        return details

    for jid in sorted(sq_jobs.keys()):
        rc, out, _ = run_cmd([SCONTROL_BIN, "-o", "show", "job", jid], timeout=CMD_TIMEOUT)
        if rc != 0 or not out.strip():
            # 数组作业有些版本用 base id 更容易查到
            base = jobid_base(jid)
            if base != jid:
                rc, out, _ = run_cmd([SCONTROL_BIN, "-o", "show", "job", base], timeout=CMD_TIMEOUT)

        if rc == 0 and out.strip():
            details[jid] = parse_scontrol_oneline(out)

    return details


def split_command_words(s):
    if not s:
        return []

    text = str(s).strip()
    if not text or text in ("(null)", "None", "null", "N/A"):
        return []

    try:
        return [x for x in shlex.split(text, posix=True) if x]
    except Exception:
        return [x for x in re.split(r"\s+", text) if x]


def classify_words(words):
    """
    对一组命令参数做低基数程序识别。
    这里不返回脚本名，只返回 python/r/java 或领域程序，避免 Grafana 高基数。
    """
    if not words:
        return None, 0

    best = canonical_from_argv(words)

    for w in words:
        prog, prio = canonical_from_base(w)
        if prog and prio > best[1]:
            best = (prog, prio)

    return best


def strip_shell_line_comment(line):
    """
    简单去掉 shell 注释。不会完美处理所有引号场景，但用于识别提交脚本里的主命令足够保守。
    """
    out = []
    quote = ""
    esc = False

    for ch in line:
        if esc:
            out.append(ch)
            esc = False
            continue

        if ch == "\\":
            out.append(ch)
            esc = True
            continue

        if quote:
            out.append(ch)
            if ch == quote:
                quote = ""
            continue

        if ch in ("'", '"'):
            quote = ch
            out.append(ch)
            continue

        if ch == "#":
            break

        out.append(ch)

    return "".join(out).strip()



def split_shell_segments(line):
    """Split a shell line on ;, &&, || and | while respecting simple quotes/escapes."""
    out = []
    buf = []
    quote = ""
    esc = False
    i = 0

    while i < len(line):
        ch = line[i]
        if esc:
            buf.append(ch)
            esc = False
            i += 1
            continue
        if ch == "\\":
            buf.append(ch)
            esc = True
            i += 1
            continue
        if quote:
            buf.append(ch)
            if ch == quote:
                quote = ""
            i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            buf.append(ch)
            i += 1
            continue

        two = line[i:i + 2]
        if two in ("&&", "||"):
            part = "".join(buf).strip()
            if part:
                out.append(part)
            buf = []
            i += 2
            continue
        if ch in (";", "|"):
            part = "".join(buf).strip()
            if part:
                out.append(part)
            buf = []
            i += 1
            continue

        buf.append(ch)
        i += 1

    part = "".join(buf).strip()
    if part:
        out.append(part)
    return out


def script_candidate_lines(content):
    """
    从 sbatch/bash 脚本中提取可能执行真实程序的行。
    忽略 module/cd/export/conda 等环境准备命令。
    """
    if not content:
        return []

    joined = []
    buf = ""

    for raw in content.splitlines():
        line = strip_shell_line_comment(raw).strip()

        if not line:
            continue

        if line.startswith("#"):
            continue

        if line.endswith("\\"):
            buf += line[:-1] + " "
            continue

        line = (buf + line).strip()
        buf = ""

        if line:
            joined.extend(split_shell_segments(line))

    if buf.strip():
        joined.extend(split_shell_segments(buf.strip()))

    skip_first = set([
        "module", "ml", "source", ".", "cd", "export", "unset", "ulimit", "umask",
        "echo", "printf", "date", "hostname", "pwd", "mkdir", "rm", "cp", "mv",
        "conda", "mamba", "micromamba", "spack", "eval", "set",
    ])

    out = []

    for line in joined:
        words = split_command_words(line)

        if not words:
            continue

        # 去掉常见前置赋值：OMP_NUM_THREADS=8 srun ...
        while words and re.match(r"^[A-Za-z_][A-Za-z0-9_]*=.*", words[0]):
            words = words[1:]

        if not words:
            continue

        first = base_name(words[0])
        if first in skip_first:
            continue

        out.append(words)

    return out


def infer_program_from_script(path):
    if not SBATCH_SCRIPT_SCAN or not path:
        return None, 0

    p = str(path).strip()

    if not p or p in ("(null)", "None", "null", "N/A"):
        return None, 0

    # 只读普通小文件，避免误读大输入文件。
    try:
        st = os.stat(p)
        if not os.path.isfile(p):
            return None, 0
        if st.st_size > MAX_SCRIPT_SCAN_BYTES:
            return None, 0
    except Exception:
        return None, 0

    try:
        with open(p, "r", encoding="utf-8", errors="replace") as f:
            content = f.read(MAX_SCRIPT_SCAN_BYTES)
    except Exception:
        return None, 0

    best = (None, 0)

    for words in script_candidate_lines(content):
        prog, prio = classify_words(words)
        if prog and prio > best[1]:
            best = (prog, prio)

    return best


def infer_program_from_process_scripts(plist):
    """Scan small script files referenced by local Slurm wrapper processes."""
    best = (None, 0)
    seen = set()

    for p in plist or []:
        for arg in (p.get("argv") or [])[1:]:
            path = str(arg).strip()
            if not path or path.startswith("-") or path in seen:
                continue
            if not (path.endswith((".sh", ".bash", ".csh", ".tcsh")) or os.path.basename(path) == "slurm_script"):
                continue
            seen.add(path)
            prog, prio = infer_program_from_script(path)
            if prog and prio > best[1]:
                best = (prog, prio)

    return best


def infer_program_from_job_metadata(jid, info, detail):
    """
    本地 /proc 为空或只识别到 wrapper 时的兜底。
    优先从 scontrol 的 Command/SubmitLine 和提交脚本内容识别真实程序。
    """
    detail = detail or {}
    best = (None, 0)
    source = ""

    # scontrol Command 通常是 sbatch 脚本路径；如果可读，扫描里面的真实命令。
    command = detail.get("Command") or ""
    prog, prio = infer_program_from_script(command)
    if prog and prio > best[1]:
        best = (prog, prio)
        source = "batch_script"

    # 有些环境的 StdOut/StdErr/WorkDir/SubmitLine 会带 app 名或脚本名。
    fields = [
        ("Command", command),
        ("SubmitLine", detail.get("SubmitLine") or ""),
        ("Name", detail.get("Name") or info.get("real_jobname") or ""),
        ("WorkDir", detail.get("WorkDir") or ""),
        ("StdOut", detail.get("StdOut") or ""),
        ("StdErr", detail.get("StdErr") or ""),
    ]

    for field, value in fields:
        words = split_command_words(value)

        if not words:
            continue

        # Command=/path/run.sh 时，先尝试脚本路径本身，再尝试 path basename。
        if field == "Command":
            prog, prio = infer_program_from_script(value)
            if prog and prio > best[1]:
                best = (prog, prio)
                source = "batch_script"

        prog, prio = classify_words(words)
        if prog and prio > best[1]:
            best = (prog, prio)
            source = "scontrol_metadata"

        # 对路径型字段，把每个路径片段也过一遍 canonical_from_base。
        for w in words:
            for part in re.split(r"[/\s:_-]+", str(w)):
                prog, prio = canonical_from_base(part)
                # WorkDir/StdOut/StdErr 只接受领域程序，避免把用户自定义目录误判成 python/java。
                if prog in DOMAIN_PROGRAMS and prio > best[1]:
                    best = (prog, prio)
                    source = "scontrol_metadata"

    if best[0]:
        return {
            "program": best[0],
            "source": source or "scontrol_metadata",
            "priority": best[1],
        }

    return None


def safe_cache_name(cluster, jobid):
    s = "%s_%s" % (cluster, clean_jobid(jobid))
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", s)


def cache_file_for_job(cluster, jobid):
    return os.path.join(PROGRAM_CACHE_DIR, safe_cache_name(cluster, jobid) + ".json")


def read_program_cache(cluster, jobid):
    if not CROSS_NODE_PROGRAM_CACHE:
        return None

    path = cache_file_for_job(cluster, jobid)

    try:
        st = os.stat(path)
        if time.time() - st.st_mtime > PROGRAM_CACHE_TTL_SECONDS:
            return None

        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return None

    program = data.get("program")

    if not program or program in ("other", "unknown"):
        return None

    return {
        "program": sanitize_label_value(program, 120),
        "processes": int(data.get("processes") or 0),
        "source_node": sanitize_label_value(data.get("node") or "", 120),
        "timestamp": int(data.get("timestamp") or 0),
    }


def read_program_cache_for_jobs(cluster, sq_jobs):
    return {
        jid: entry
        for jid in sq_jobs
        for entry in [read_program_cache(cluster, jid)]
        if entry
    }


def write_program_cache(cluster, node, results):
    """
    只有本节点真实识别到 local_process 时才写缓存。
    空闲节点读到缓存后显示成 remote_cache，不再显示 other。
    """
    if not CROSS_NODE_PROGRAM_CACHE:
        return

    try:
        os.makedirs(PROGRAM_CACHE_DIR, exist_ok=True)
    except Exception:
        return

    now = int(time.time())

    for jid, r in results.items():
        if r.get("source") != "local_process":
            continue

        program = r.get("program")
        if not program or program in ("other", "unknown"):
            continue

        data = {
            "cluster": cluster,
            "node": node,
            "jobid": jid,
            "program": program,
            "processes": int(r.get("processes") or 0),
            "timestamp": now,
        }

        path = cache_file_for_job(cluster, jid)

        try:
            fd, tmp = tempfile.mkstemp(
                prefix=os.path.basename(path) + ".",
                suffix=".tmp",
                dir=PROGRAM_CACHE_DIR
            )
            with os.fdopen(fd, "w") as f:
                json.dump(data, f, sort_keys=True)
            os.rename(tmp, path)
        except Exception:
            try:
                if "tmp" in locals() and os.path.exists(tmp):
                    os.unlink(tmp)
            except Exception:
                pass


def proc_base_candidates(proc):
    arr = []

    if proc.get("argv"):
        arr.append(base_name(proc["argv"][0]))

    arr.append(base_name(proc.get("exe_path", "")))
    arr.append(base_name(proc.get("exe_base", "")))
    arr.append(base_name(proc.get("comm", "")))

    out = []
    seen = set()
    for x in arr:
        if x and x not in seen:
            out.append(x)
            seen.add(x)
    return out


def is_idle_allocation(plist):
    """
    True when a Slurm allocation only has wrappers/session keepalive processes,
    for example slurm_script -> sleep 360000, plus sshd/bash/tmux.
    The caller classifies these jobs as program="sleep" to keep them out of other.
    """
    if not plist:
        return False

    saw_keepalive = False

    for p in plist:
        # If any process is recognized as a real program, this is not idle.
        prog, _ = classify_proc(p)
        if prog:
            return False

        bases = proc_base_candidates(p)
        if not bases:
            continue

        recognized_wrapper_or_idle = False
        for b in bases:
            if b in ("sleep", "tail"):
                saw_keepalive = True
                recognized_wrapper_or_idle = True
                continue
            if b in IGNORE_BASES:
                recognized_wrapper_or_idle = True
                continue
            if SLURMSTEPD_DYNAMIC_RE.match(b):
                recognized_wrapper_or_idle = True
                continue

        if not recognized_wrapper_or_idle:
            return False

    return saw_keepalive


def is_wrapper_only_allocation(plist):
    """
    True when there are local job processes but they are only Slurm/shell/ssh/tmux wrappers.
    Unlike is_idle_allocation(), it does not require an explicit sleep process.
    """
    if not plist:
        return False

    for p in plist:
        prog, _ = classify_proc(p)
        if prog:
            return False

        bases = proc_base_candidates(p)
        if not bases:
            continue

        if not any((b in IGNORE_BASES) or SLURMSTEPD_DYNAMIC_RE.match(b) for b in bases):
            return False

    return True


def classify_jobs(sq_jobs, procs, job_details=None, program_cache=None):
    job_details = job_details or {}
    program_cache = program_cache or {}
    job_to_procs = defaultdict(list)

    for p in procs.values():
        jid = p.get("assigned_jobid")
        if jid in sq_jobs:
            job_to_procs[jid].append(p)

    results = {}
    local_matched = 0
    fallback_squeue = 0
    other_fallback = 0

    for jid, info in sorted(sq_jobs.items(), key=lambda kv: kv[0]):
        plist = job_to_procs.get(jid, [])

        if plist:
            local_matched += 1

        cand = Counter()
        prios = {}
        scripts = Counter()

        for p in plist:
            prog, prio = classify_proc(p)

            if prog:
                cand[prog] += 1
                prios[prog] = max(prios.get(prog, 0), prio)

        if cand:
            program = sorted(
                cand.keys(),
                key=lambda x: (-prios.get(x, 0), -cand[x], x)
            )[0]
            source = "local_process"
            processes = len(plist)
        else:
            proc_script_prog, _ = infer_program_from_process_scripts(plist)
            cache_entry = program_cache.get(jid)
            meta_entry = infer_program_from_job_metadata(jid, info, job_details.get(jid))

            if proc_script_prog:
                program = proc_script_prog
                source = "local_script"
                processes = len(plist)
            elif cache_entry:
                program = cache_entry["program"]
                source = "remote_cache"
                if plist:
                    processes = len(plist)
                elif REMOTE_CACHE_COPY_PROCESS_COUNT:
                    processes = int(cache_entry.get("processes") or 0)
                else:
                    processes = 0
            elif meta_entry:
                program = meta_entry["program"]
                source = meta_entry["source"]
                processes = len(plist)
            elif plist and is_idle_allocation(plist):
                # 用户只是拿 Slurm 资源占位时，常见形态是 slurm_script/bash + sleep/tail。
                # 这种不要再归到 other，也不要显示成 idle_allocation，直接按用户习惯展示为 sleep。
                program = "sleep"
                source = "sleep_only"
                processes = len(plist)
            elif plist and is_wrapper_only_allocation(plist):
                program = "interactive_session"
                source = "wrapper_only"
                processes = len(plist)
            else:
                program = "other"

                if plist:
                    source = "other_fallback"
                    other_fallback += 1
                    processes = len(plist)
                else:
                    source = "fallback_squeue"
                    fallback_squeue += 1
                    processes = 0

        for p in plist:
            script = extract_script_info(p.get("argv") or [], program)
            if script:
                scripts[script] += 1

        script_name = ""
        if scripts:
            script_name = scripts.most_common(1)[0][0]

        results[jid] = {
            "jobid": jid,
            "user": info["user"],
            "state": info["state"],
            "jobname": info["jobname"],
            "program": program,
            "script": script_name,
            "source": source,
            "processes": processes,
        }

    return results, local_matched, fallback_squeue, other_fallback

def atomic_write(path, content):
    d = os.path.dirname(path)

    if d and not os.path.isdir(d):
        os.makedirs(d, exist_ok=True)

    fd, tmp = tempfile.mkstemp(
        prefix=os.path.basename(path) + ".",
        suffix=".tmp",
        dir=d or None
    )

    try:
        with os.fdopen(fd, "w") as f:
            f.write(content)

        os.rename(tmp, path)
    finally:
        try:
            if os.path.exists(tmp):
                os.unlink(tmp)
        except Exception:
            pass


def render_success(
    cluster,
    node,
    sq_jobs,
    bad_lines,
    extra_jobids,
    local_jobid_map,
    results,
    local_matched,
    fallback_squeue,
    other_fallback
):
    lines = []
    base = {"cluster": cluster, "node": node}

    help_type(lines, "slurm_real_program_local_collect_timestamp_seconds", "Collection timestamp.")
    emit_metric(lines, "slurm_real_program_local_collect_timestamp_seconds", base, int(time.time()))

    help_type(lines, "slurm_real_program_local_up", "1 if collector ran successfully, else 0.")
    emit_metric(lines, "slurm_real_program_local_up", base, 1)

    help_type(lines, "slurm_real_program_local_squeue_jobs_total", "Active jobs on this node from squeue.")
    emit_metric(lines, "slurm_real_program_local_squeue_jobs_total", base, len(sq_jobs))

    help_type(lines, "slurm_real_program_local_job_count", "Compatibility metric: active jobs on this node from squeue.")
    emit_metric(lines, "slurm_real_program_local_job_count", base, len(sq_jobs))

    help_type(lines, "slurm_real_program_local_jobs_with_local_process_total", "Active jobs on this node that matched at least one local process.")
    emit_metric(lines, "slurm_real_program_local_jobs_with_local_process_total", base, local_matched)

    help_type(lines, "slurm_real_program_local_fallback_squeue_jobs_total", "Jobs from squeue that did not match local /proc processes.")
    emit_metric(lines, "slurm_real_program_local_fallback_squeue_jobs_total", base, fallback_squeue)

    help_type(lines, "slurm_real_program_local_other_fallback_jobs_total", "Jobs with local processes but no program rule matched.")
    emit_metric(lines, "slurm_real_program_local_other_fallback_jobs_total", base, other_fallback)

    help_type(lines, "slurm_real_program_local_extra_local_jobs_total", "Local job IDs found in /proc but not present in squeue baseline.")
    emit_metric(lines, "slurm_real_program_local_extra_local_jobs_total", base, len(extra_jobids))

    help_type(lines, "slurm_real_program_local_local_jobid_map_total", "Local slurmd job IDs mapped to squeue job IDs.")
    emit_metric(lines, "slurm_real_program_local_local_jobid_map_total", base, len(local_jobid_map))

    remote_cache_jobs = sum(1 for r in results.values() if r.get("source") == "remote_cache")
    metadata_jobs = sum(1 for r in results.values() if r.get("source") in ("scontrol_metadata", "batch_script", "local_script"))
    help_type(lines, "slurm_real_program_local_remote_cache_jobs_total", "Jobs classified by cross-node cache from another node.")
    emit_metric(lines, "slurm_real_program_local_remote_cache_jobs_total", base, remote_cache_jobs)
    help_type(lines, "slurm_real_program_local_metadata_fallback_jobs_total", "Jobs classified by Slurm metadata or batch script fallback.")
    emit_metric(lines, "slurm_real_program_local_metadata_fallback_jobs_total", base, metadata_jobs)

    help_type(lines, "slurm_real_program_local_squeue_parse_bad_lines_total", "Bad squeue output lines skipped by parser.")
    emit_metric(lines, "slurm_real_program_local_squeue_parse_bad_lines_total", base, bad_lines)

    help_type(lines, "slurm_real_program_local_scrape_success", "1 if scrape succeeded, else 0.")
    emit_metric(lines, "slurm_real_program_local_scrape_success", base, 1)

    program_jobs = Counter()
    program_procs = Counter()

    for r in results.values():
        user_label = r["user"] if EXPORT_PROGRAM_USER else "all"
        k = (r["program"], user_label, r["state"])

        program_jobs[k] += 1
        program_procs[k] += r["processes"]

    help_type(lines, "slurm_real_program_local_program_jobs", "Number of jobs classified to a program on this node.")

    for (program, user, state), val in sorted(program_jobs.items()):
        labels = dict(base)
        labels.update({
            "program": program,
            "user": user,
            "state": state,
        })
        emit_metric(lines, "slurm_real_program_local_program_jobs", labels, val)

    help_type(lines, "slurm_real_program_local_program_processes", "Number of processes, main plus children, for jobs classified to a program on this node.")

    for (program, user, state), val in sorted(program_procs.items()):
        labels = dict(base)
        labels.update({
            "program": program,
            "user": user,
            "state": state,
        })
        emit_metric(lines, "slurm_real_program_local_program_processes", labels, val)

    help_type(lines, "slurm_real_program_local_job_processes", "Processes, main plus children, for a job on this node.")
    help_type(lines, "slurm_real_program_local_job_present", "Whether the job exists in squeue baseline on this node.")
    help_type(lines, "slurm_real_program_local_job_info", "Compatibility metric, value is always 1 for a job on this node.")

    if EXPORT_PER_JOB:
        for jid, r in sorted(results.items(), key=lambda kv: kv[0]):
            labels = dict(base)
            labels.update({
                "jobid": r["jobid"],
                "jobname": r["jobname"],
                "user": r["user"],
                "state": r["state"],
                "program": r["program"],
                "source": r["source"],
            })

            emit_metric(lines, "slurm_real_program_local_job_processes", labels, r["processes"])
            emit_metric(lines, "slurm_real_program_local_job_present", labels, 1)
            emit_metric(lines, "slurm_real_program_local_job_info", labels, 1)

    if EXPORT_SCRIPT_INFO:
        help_type(lines, "slurm_real_program_local_job_script_info", "Detected script name for interpreter-based jobs. Value is always 1.")

        for jid, r in sorted(results.items(), key=lambda kv: kv[0]):
            if not r.get("script"):
                continue

            labels = dict(base)
            labels.update({
                "jobid": r["jobid"],
                "user": r["user"],
                "state": r["state"],
                "program": r["program"],
                "script": r["script"],
            })
            emit_metric(lines, "slurm_real_program_local_job_script_info", labels, 1)

    lines.append("")
    return "\n".join(lines)


def render_failure(cluster, node, err):
    lines = []
    base = {"cluster": cluster, "node": node}

    help_type(lines, "slurm_real_program_local_collect_timestamp_seconds", "Collection timestamp.")
    emit_metric(lines, "slurm_real_program_local_collect_timestamp_seconds", base, int(time.time()))

    help_type(lines, "slurm_real_program_local_up", "1 if collector ran successfully, else 0.")
    emit_metric(lines, "slurm_real_program_local_up", base, 0)

    help_type(lines, "slurm_real_program_local_scrape_success", "1 if scrape succeeded, else 0.")
    emit_metric(lines, "slurm_real_program_local_scrape_success", base, 0)

    help_type(lines, "slurm_real_program_local_error_info", "Last collector error. Value is always 1 when scrape failed.")
    emit_metric(
        lines,
        "slurm_real_program_local_error_info",
        dict(base, error=sanitize_label_value(err, 180)),
        1
    )

    lines.append("")
    return "\n".join(lines)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Collect Slurm job real program metrics from local /proc and Slurm metadata."
    )
    parser.add_argument("--cluster", default=None, help="Override cluster label, for example hanhai22.")
    parser.add_argument("--node", default=None, help="Override node name; default uses SLURMD_NODENAME or hostname.")
    parser.add_argument("--output", default=None, help="Output prometheus textfile path.")
    return parser.parse_args()


def main():
    global TEXTFILE_PATH

    args = parse_args()

    if args.output:
        TEXTFILE_PATH = args.output

    node = sanitize_label_value(
        args.node or os.environ.get("NODE_NAME") or os.environ.get("SLURMD_NODENAME") or short_hostname(),
        120
    )

    cluster = sanitize_label_value(args.cluster, 120) if args.cluster else get_cluster_name()

    try:
        sq_jobs, bad_lines = get_squeue_jobs(node)

        match_jobid, user_jobs, local_jobid_map = build_job_matcher(sq_jobs)

        job_details = get_scontrol_job_details(sq_jobs)

        program_cache = read_program_cache_for_jobs(cluster, sq_jobs)

        procs, extra_jobids = scan_procs(match_jobid)

        attach_fallback_processes(procs, sq_jobs, user_jobs)

        results, local_matched, fallback_squeue, other_fallback = classify_jobs(
            sq_jobs,
            procs,
            job_details=job_details,
            program_cache=program_cache,
        )

        write_program_cache(cluster, node, results)

        content = render_success(
            cluster,
            node,
            sq_jobs,
            bad_lines,
            extra_jobids,
            local_jobid_map,
            results,
            local_matched,
            fallback_squeue,
            other_fallback,
        )

    except Exception as e:
        content = render_failure(cluster, node, str(e))

    atomic_write(TEXTFILE_PATH, content)


if __name__ == "__main__":
    main()

