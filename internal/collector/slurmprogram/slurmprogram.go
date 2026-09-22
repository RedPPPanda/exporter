// slurm_real_program_local_collect_fix_0727.go
// Go replacement for the Python collector dated 2026-07-27.
// It preserves real Slurm job names, Roary/PRANK workflow detection,
// curated HPC application rules, /proc matching, metadata fallback,
// optional cross-node cache, and Prometheus textfile output.
package slurmprogram

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	osuser "os/user"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"node-metrics-exporter/internal/collector/slurmparse"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

func envString(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

func envBool(key string, def bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok {
		return def
	}
	return v == "1"
}

func envInt(key string, def int) int {
	v, ok := os.LookupEnv(key)
	if !ok {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return def
	}
	return n
}

func splitNonEmptyCSV(s string) []string {
	var out []string
	for _, x := range strings.Split(s, ",") {
		x = strings.TrimSpace(x)
		if x != "" {
			out = append(out, x)
		}
	}
	return out
}

var (
	textfilePath = envString("TEXTFILE_PATH", "/var/lib/node_exporter/textfile_collector/slurm_real_program_local.prom")
	procRoot     = "/proc"
	squeueBin    = envString("SQUEUE_BIN", "squeue")
	scontrolBin  = envString("SCONTROL_BIN", "scontrol")
	cmdTimeout   = envInt("SLURM_REAL_PROGRAM_CMD_TIMEOUT", 8)
	activeStates = splitNonEmptyCSV(envString("SLURM_ACTIVE_STATES", "R,CG"))

	exportPerJob                = envBool("EXPORT_PER_JOB", true)
	exportProgramUser           = envBool("EXPORT_PROGRAM_USER", true)
	exportScriptInfo            = envBool("EXPORT_SCRIPT_INFO", false)
	userUnknownJobProcFallback  = envBool("USER_UNKNOWN_JOB_PROC_FALLBACK", true)
	scontrolJobFallback         = envBool("SCONTROL_JOB_FALLBACK", true)
	sbatchScriptScan            = envBool("SBATCH_SCRIPT_SCAN", true)
	crossNodeProgramCache       = envBool("CROSS_NODE_PROGRAM_CACHE", false)
	remoteCacheCopyProcessCount = envBool("REMOTE_CACHE_COPY_PROCESS_COUNT", true)
	programCacheTTLSeconds      = envInt("SLURM_REAL_PROGRAM_CACHE_TTL_SECONDS", 1800)
	programCacheDir             = envString("SLURM_REAL_PROGRAM_CACHE_DIR", "/var/tmp/slurm_real_program_cache")
	maxScriptScanBytes          = envInt("SLURM_REAL_PROGRAM_MAX_SCRIPT_SCAN_BYTES", 256*1024)
	genericExecutableFallback   = envBool("GENERIC_EXECUTABLE_FALLBACK", true)
	genericProgramMaxLen        = envInt("SLURM_REAL_PROGRAM_GENERIC_MAX_LEN", 80)
)

// readPathHook and procOwnerUIDFunc are intentionally small test seams. The
// production path uses the real procfs/cgroup filesystem; tests can construct
// isolated fixtures without changing collector semantics.
var readPathHook func(string)

var procOwnerUIDFunc = procOwnerUID

type stringSet map[string]struct{}

func newSet(items ...string) stringSet {
	s := make(stringSet, len(items))
	for _, x := range items {
		s[x] = struct{}{}
	}
	return s
}

func (s stringSet) has(x string) bool {
	_, ok := s[x]
	return ok
}

func unionSet(a, b stringSet) stringSet {
	out := make(stringSet, len(a)+len(b))
	for k := range a {
		out[k] = struct{}{}
	}
	for k := range b {
		out[k] = struct{}{}
	}
	return out
}

var stateMap = map[string]string{
	"R":          "RUNNING",
	"RUNNING":    "RUNNING",
	"CG":         "COMPLETING",
	"COMPLETING": "COMPLETING",
}

var wrapperBases = newSet(
	"sh", "bash", "dash", "zsh", "csh", "tcsh", "ksh", "fish",
	"env", "nohup", "timeout", "time", "setsid", "nice", "ionice",
	"slurm_script", "slurmstepd", "slurmd", "srun", "salloc", "sbatch", "scrun",
	"mpirun", "mpiexec", "mpiexec.hydra", "hydra_launcher", "hydra_pmi_proxy", "pmi_proxy",
	"orted", "orterun", "prterun", "prted", "jsrun", "ibrun", "aprun",
	"singularity", "apptainer", "docker", "podman", "enroot", "ch-run",
	"ssh", "sshd", "tmux", "screen",
)

var utilityBases = newSet(
	"tee", "cat", "grep", "egrep", "fgrep", "awk", "sed", "cut", "sort", "uniq", "tr", "wc",
	"head", "tail", "xargs", "date", "sleep", "dirname", "basename", "realpath", "readlink",
	"cp", "mv", "rm", "mkdir", "rmdir", "mktemp", "ln", "touch", "chmod", "chown", "hostname",
	"ps", "pgrep", "pkill", "pstree", "which", "whereis", "ldd", "ldconfig",
	"tar", "gzip", "gunzip", "bgzip", "pigz", "zcat", "bzip2", "bunzip2", "xz", "unxz", "zip", "unzip",
	"modulecmd", "lmod", "lua", "tclsh",
)

var ignoreBases = unionSet(wrapperBases, utilityBases)

var (
	interpreterRE       = regexp.MustCompile(`^(python([0-9]+(\.[0-9]+)?)?|pypy([0-9]+)?)$`)
	slurmstepdDynamicRE = regexp.MustCompile(`^slurmstepd[_-][0-9]+(?:_[0-9]+)?(?:\.[0-9]+)?$`)
	gaussianLinkRE      = regexp.MustCompile(`^l[0-9]{3,4}(\.exe)?$`)
	mt3dRE              = regexp.MustCompile(`^mt3d([._-].*)?(\.exe)?$`)
	vaspRE              = regexp.MustCompile(`^vasp($|[._-].*)`)
	cp2kRE              = regexp.MustCompile(`^cp2k(\.(psmp|popt|ssmp|sopt|sdbg|dbg))?$`)
	lammpsRE            = regexp.MustCompile(`^(lmp|lmp_.*|lammps|lammps_.*)$`)
	openfoamRE          = regexp.MustCompile(`^(simplefoam|pimplefoam|icofoam|interfoam|reactingfoam|rho.*foam|buoyant.*foam|chtmultiregionfoam|foam.*|openfoam.*)$`)
	flukaRE             = regexp.MustCompile(`^(fluka.*|rfluka|flukadpm3|flukahp)$`)
	namdRE              = regexp.MustCompile(`^(namd|namd2|namd3)(\..*)?$`)
	gromacsRE           = regexp.MustCompile(`^(gmx|gmx_mpi|mdrun|mdrun_mpi|gromacs)(\..*)?$`)
	amberRE             = regexp.MustCompile(`^(pmemd|pmemd\.cuda|pmemd\.mpi|sander|sander\.mpi|amber)$`)
	vtmRE               = regexp.MustCompile(`^(encoderapp|decoderapp|parcat|streammergeapp|vtm([._-].*)?|encoder_lowdelay_vtm.*)$`)
	xplorRE             = regexp.MustCompile(`^(xplor|xplor-nih)([._-].*)?$`)
	openqminRE          = regexp.MustCompile(`^(openqmin|open-qmin)([._-].*)?$`)
	cadoNFSRE           = regexp.MustCompile(`^(cado-nfs|cado-nfs\.py|las|las[_-].*|polyselect|polyselect[_-].*)$`)
	wrfRE               = regexp.MustCompile(`^(wrf\.exe|real\.exe|geogrid\.exe|ungrib\.exe|metgrid\.exe)$`)
	ansysRE             = regexp.MustCompile(`^(fluent|cfx5solve|ansys[0-9]*|ansysli_server)$`)
	comsolRE            = regexp.MustCompile(`^(comsol|comsolbatch)$`)
	abaqusRE            = regexp.MustCompile(`^(abaqus|standard|explicit|pre)$`)
	openmxRE            = regexp.MustCompile(`^(openmx|openmx_mpi)(\..*)?$`)

	amrvacRE      = regexp.MustCompile(`^amrvac(?:[._-].*)?$`)
	iconRE        = regexp.MustCompile(`^icon(?:\.exe)?$`)
	dqmcRE        = regexp.MustCompile(`^dqmc(?:[._-].*)?(?:\.x|\.exe|\.out)?$`)
	opencfdRE     = regexp.MustCompile(`^opencfd(?:[._-].*)?(?:\.out|\.exe)?$`)
	bismarkRE     = regexp.MustCompile(`^(?:bismark|bismark_methylation_extractor|deduplicate_bismark|bam2nuc|coverage2cytosine)(?:\.pl)?$`)
	wolframRE     = regexp.MustCompile(`^(?:wolframkernel|mathkernel|mathematica)(?:\.bin|\.exe)?$`)
	deconwolfRE   = regexp.MustCompile(`^(?:deconwolf|deconwolf-cli)$`)
	roaryMainRE   = regexp.MustCompile(`^roary(?:\.pl)?$`)
	roaryHelperRE = regexp.MustCompile(`^(?:pan_genome_post_analysis|protein_alignment_from_nucleotides)$`)
	prankRE       = regexp.MustCompile(`^prank(?:\.exe)?$`)
	wannier90RE   = regexp.MustCompile(`^(wannier90|postw90)(\..*)?$`)
)

var qeBases = newSet(
	"pw.x", "ph.x", "cp.x", "pp.x", "dos.x", "bands.x", "projwfc.x", "matdyn.x", "q2r.x",
	"neb.x", "turbo_lanczos.x", "turbo_spectrum.x", "xspectra.x", "pwcond.x",
)

var exactBaseMap = map[string]string{
	// Quantum chemistry / materials
	"g16": "gaussian", "g09": "gaussian", "g03": "gaussian", "gaussian": "gaussian",
	"orca": "orca", "orca.bin": "orca", "nwchem": "nwchem", "qchem": "qchem", "qchem.exe": "qchem",
	"psi4": "psi4", "xtb": "xtb", "abacus": "abacus", "abacus.mpi": "abacus", "siesta": "siesta", "siesta.mpi": "siesta",
	"wannier90": "wannier90", "wannier90.x": "wannier90", "postw90": "wannier90", "postw90.x": "wannier90",

	// Groundwater / geoscience
	"mt3d": "mt3d", "mt3dms": "mt3d", "mt3dusgs": "mt3d", "mt3d-usgs": "mt3d",
	"mf6": "modflow", "mf2005": "modflow", "mfnwt": "modflow", "modflow": "modflow",

	// MD / CFD
	"namd2": "namd", "namd3": "namd", "namd": "namd",
	"gmx": "gromacs", "gmx_mpi": "gromacs", "mdrun": "gromacs", "mdrun_mpi": "gromacs",
	"pmemd": "amber", "pmemd.cuda": "amber", "pmemd.mpi": "amber", "sander": "amber", "sander.mpi": "amber",

	// Video coding / structure biology / liquid crystal simulation
	"encoderapp": "vtm", "decoderapp": "vtm", "parcat": "vtm", "streammergeapp": "vtm",
	"xplor": "xplor", "xplor-nih": "xplor", "openqmin": "openqmin", "open-qmin": "openqmin",

	// Number theory / weather / CAE / additional materials apps
	"cado-nfs": "cado-nfs", "cado-nfs.py": "cado-nfs", "las": "cado-nfs", "polyselect": "cado-nfs",
	"wrf.exe": "wrf", "real.exe": "wrf", "geogrid.exe": "wrf", "ungrib.exe": "wrf", "metgrid.exe": "wrf",
	"fluent": "ansys", "cfx5solve": "ansys", "comsol": "comsol", "comsolbatch": "comsol",
	"abaqus": "abaqus", "openmx": "openmx", "openmx_mpi": "openmx",

	// Common runtimes / interpreters
	"matlab": "matlab", "matlab_helper": "matlab", "julia": "julia", "r": "r", "rscript": "r", "java": "java",
	"python": "python", "python2": "python", "python3": "python", "python3.6": "python", "python3.7": "python",
	"python3.8": "python", "python3.9": "python", "python3.10": "python", "python3.11": "python", "python3.12": "python",
	"pypy": "python", "pypy3": "python",

	// AI / data tools
	"relion_refine_mpi": "relion", "relion_refine": "relion", "relion": "relion",
	"alphafold": "alphafold", "colabfold_batch": "colabfold", "colabfold": "colabfold", "codex": "codex",

	// Local/site applications
	"scatt_gpu.exe": "gaussian_splatting", "scatt_gpu": "gaussian_splatting", "scatt.gpu": "gaussian_splatting",
	"gsplat": "gaussian_splatting", "splatfacto": "gaussian_splatting",
	"halign": "halign", "halign-g1": "halign", "halign-g2": "halign", "halign_g1": "halign", "halign_g2": "halign", "mynuc1": "halign",
	"corsair_rhybrid": "corsair", "corsair": "corsair",
	"amrvac": "amrvac", "icon": "icon", "icon.exe": "icon", "dqmc": "dqmc", "opencfd": "opencfd",
	"deconwolf": "deconwolf", "deconwolf-cli": "deconwolf",
	"wolframkernel": "mathematica", "mathkernel": "mathematica", "mathematica": "mathematica",
	"bismark": "bismark", "bismark_methylation_extractor": "bismark", "deduplicate_bismark": "bismark",
	"bam2nuc": "bismark", "coverage2cytosine": "bismark",
	"roary": "roary", "roary.pl": "roary", "pan_genome_post_analysis": "roary",
	"protein_alignment_from_nucleotides": "roary", "prank": "prank",
	"perl": "perl", "perl5": "perl", "ruby": "ruby", "node": "node", "nodejs": "node", "ipython": "python", "ipython3": "python",

	// Bioinformatics
	"blastn": "blast", "blastp": "blast", "blastx": "blast", "tblastn": "blast", "tblastx": "blast", "makeblastdb": "blast",
	"bwa": "bwa", "bwa-mem2": "bwa", "bowtie2": "bowtie2", "samtools": "samtools", "bcftools": "bcftools",
	"hisat2": "hisat2", "hisat2-align-s": "hisat2", "star": "star", "star-avx": "star", "cellranger": "cellranger",
	"minimap2": "minimap2", "fastqc": "fastqc", "multiqc": "multiqc", "fastp": "fastp", "seqkit": "seqkit",
	"cutadapt": "cutadapt", "trimmomatic": "trimmomatic", "trim_galore": "trim_galore", "trim-galore": "trim_galore",
	"kraken2": "kraken2", "bracken": "bracken", "metaphlan": "metaphlan", "humann": "humann", "humann3": "humann",
	"spades.py": "spades", "spades": "spades", "megahit": "megahit", "prodigal": "prodigal", "prokka": "prokka", "diamond": "diamond",
	"prefetch": "prefetch", "fastq-dump": "fastq-dump", "fasterq-dump": "fasterq-dump", "sam-dump": "sam-dump",
	"vdb-config": "sra-tools", "vdb-validate": "sra-tools",
	"bbmap": "bbmap", "bbmap.sh": "bbmap", "align2.bbmap": "bbmap",
	"bbduk.sh": "bbtools", "bbduk": "bbtools", "bbsplit.sh": "bbtools", "bbmerge.sh": "bbtools",
	"reformat.sh": "bbtools", "dedupe.sh": "bbtools", "clumpify.sh": "bbtools", "bbnorm.sh": "bbtools",
	"gatk": "gatk", "gatk3": "gatk", "gatk4": "gatk", "picard": "picard",
}

var domainPrograms = newSet(
	"gaussian", "vasp", "qe", "wannier90", "cp2k", "abacus", "siesta", "orca", "nwchem", "qchem", "psi4", "xtb",
	"lammps", "gromacs", "amber", "namd", "openfoam", "fluka", "mt3d", "modflow",
	"blast", "bwa", "bowtie2", "samtools", "bcftools", "hisat2", "star", "cellranger",
	"minimap2", "fastqc", "multiqc", "fastp", "seqkit", "cutadapt", "trimmomatic", "trim_galore",
	"kraken2", "bracken", "metaphlan", "humann", "spades", "megahit", "prodigal", "prokka", "diamond",
	"prefetch", "fastq-dump", "fasterq-dump", "sam-dump", "sra-tools", "bbmap", "bbtools", "gatk", "picard",
	"vtm", "xplor", "openqmin", "relion", "alphafold", "colabfold", "codex",
	"cado-nfs", "wrf", "ansys", "comsol", "abaqus", "openmx",
	"gaussian_splatting", "corsair", "hamers", "halign", "deconwolf", "opencfd", "amrvac", "icon", "dqmc", "bismark", "mathematica",
	"roary", "prank",
)

var interpreterPrograms = newSet("python", "r", "julia", "matlab", "java", "perl", "ruby", "node")
var runtimeWrapperBases = newSet("python", "python2", "python3", "pypy", "pypy3", "perl", "perl5", "ruby", "java", "node", "nodejs", "r", "rscript", "julia")

var genericProgramDeny = newSet("main", "a.out", "run", "runner", "worker", "server", "client", "launcher", "test", "example", "demo", "unknown", "none")
var genericScriptExtensions = []string{".sh", ".bash", ".csh", ".tcsh", ".zsh", ".py", ".pyc", ".r", ".pl", ".rb"}

type JobInfo struct {
	JobID       string
	User        string
	State       string
	JobName     string
	RealJobName string
	NodeList    string
}

type ProcInfo struct {
	PID           int
	PPID          int
	UID           int
	User          string
	Comm          string
	Argv          []string
	ExePath       string
	ExeBase       string
	CwdPath       string
	Env           map[string]string
	AssignedJobID string
	RawJobIDs     []string
}

type discoveredJob struct {
	pids     map[int]bool
	pidOrder []int
}

type procUIDFilter struct {
	min          int
	max          int
	excludeUIDs  map[int]struct{}
	excludeUsers map[string]struct{}
	systemUIDs   map[int]struct{}
}

func hasString(values map[string]struct{}, value string) bool {
	_, ok := values[value]
	return ok
}

type ProgramScore struct {
	Program  string
	Priority int
}

type CacheEntry struct {
	Program    string
	Processes  int
	SourceNode string
	Timestamp  int64
}

type JobResult struct {
	JobID     string
	User      string
	State     string
	JobName   string
	Program   string
	Script    string
	Source    string
	Processes int
}

type metricKey struct {
	Program string
	User    string
	State   string
}

type configuredRegexRule struct {
	re      *regexp.Regexp
	program string
}

var configuredRegexRules []configuredRegexRule

func runCmd(parent context.Context, cmd []string, timeoutSec int) (int, string, string) {
	if len(cmd) == 0 {
		return 127, "", "empty command"
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx := parent
	cancel := func() {}
	if timeoutSec > 0 {
		ctx, cancel = context.WithTimeout(parent, time.Duration(timeoutSec)*time.Second)
	}
	defer cancel()

	c := exec.CommandContext(ctx, cmd[0], cmd[1:]...)
	var stdout, stderr bytes.Buffer
	c.Stdout = &stdout
	c.Stderr = &stderr
	err := c.Run()
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return 124, "", "timeout"
	}
	if err == nil {
		return 0, stdout.String(), stderr.String()
	}
	if ee, ok := err.(*exec.ExitError); ok {
		return ee.ExitCode(), stdout.String(), stderr.String()
	}
	return 127, stdout.String(), err.Error()
}

// commandRunner is kept injectable so collector tests can assert which
// scheduler commands are (or are not) used by a collection mode.
var commandRunner = runCmd

func shortHostname() string {
	hn, err := os.Hostname()
	if err != nil || hn == "" {
		return "unknown"
	}
	return strings.SplitN(hn, ".", 2)[0]
}

func sanitizeLabelValue(v string, maxLen int) string {
	s := strings.TrimSpace(v)
	if len(s) > maxLen {
		s = s[:maxLen]
	}
	return s
}

func getClusterName(ctx context.Context, schedulerEnabled bool) string {
	for _, k := range []string{"CLUSTER", "SLURM_CLUSTER_NAME"} {
		if v := os.Getenv(k); v != "" {
			return sanitizeLabelValue(v, 120)
		}
	}
	hn, _ := os.Hostname()
	re := regexp.MustCompile(`(?i)(hanhai[0-9]+)`)
	if m := re.FindStringSubmatch(hn); len(m) > 1 {
		return strings.ToLower(m[1])
	}
	if !schedulerEnabled {
		return envString("CLUSTER_FALLBACK", "unknown")
	}
	rc, out, _ := commandRunner(ctx, []string{scontrolBin, "show", "config"}, 5)
	if rc == 0 {
		reConfig := regexp.MustCompile(`(?m)^\s*ClusterName\s*=\s*(\S+)`)
		if m := reConfig.FindStringSubmatch(out); len(m) > 1 {
			return sanitizeLabelValue(m[1], 120)
		}
	}
	return envString("CLUSTER_FALLBACK", "unknown")
}

func promEscape(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	return v
}

func emitMetric(lines *[]string, name string, labels map[string]string, value any) {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf(`%s="%s"`, k, promEscape(labels[k])))
	}
	*lines = append(*lines, fmt.Sprintf("%s{%s} %v", name, strings.Join(parts, ","), value))
}

func helpType(lines *[]string, name, helpText string, typ ...string) {
	t := "gauge"
	if len(typ) > 0 && typ[0] != "" {
		t = typ[0]
	}
	*lines = append(*lines, fmt.Sprintf("# HELP %s %s", name, helpText))
	*lines = append(*lines, fmt.Sprintf("# TYPE %s %s", name, t))
}

func normalizeState(st string) string {
	s := strings.ToUpper(strings.TrimSpace(st))
	if v, ok := stateMap[s]; ok {
		return v
	}
	return s
}

var cleanJobIDRE = regexp.MustCompile(`^([0-9]+(?:_[0-9]+)?)`)

func cleanJobID(jobID string) string {
	s := strings.TrimSpace(jobID)
	if i := strings.IndexByte(s, '.'); i >= 0 {
		s = s[:i]
	}
	if m := cleanJobIDRE.FindStringSubmatch(s); len(m) > 1 {
		return m[1]
	}
	return s
}

func jobIDBase(jobID string) string {
	s := jobID
	if i := strings.IndexByte(s, '_'); i >= 0 {
		s = s[:i]
	}
	if i := strings.IndexByte(s, '.'); i >= 0 {
		s = s[:i]
	}
	return s
}

var validJobIDRE = regexp.MustCompile(`^[0-9]+(?:_[0-9]+)?$`)

func getSqueueJobs(ctx context.Context, node string) (map[string]*JobInfo, int, error) {
	format := slurmparse.Format("%i", "%u", "%T", "%j", "%N")
	cmd := []string{squeueBin, "-h", "-w", node, "-t", strings.Join(activeStates, ","), "-o", format}
	rc, out, errText := commandRunner(ctx, cmd, cmdTimeout)
	if rc != 0 {
		return nil, 0, fmt.Errorf("squeue failed rc=%d err=%s", rc, strings.TrimSpace(errText))
	}
	jobs := make(map[string]*JobInfo)
	bad := 0
	scanner := bufio.NewScanner(strings.NewReader(out))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts, ok := slurmparse.SplitExact(line, 5)
		if !ok {
			bad++
			continue
		}
		jid := cleanJobID(parts[0])
		if !validJobIDRE.MatchString(jid) {
			bad++
			continue
		}
		realJobName := sanitizeLabelValue(parts[3], 160)
		if realJobName == "" {
			realJobName = "unnamed"
		}
		jobs[jid] = &JobInfo{
			JobID: jid, User: sanitizeLabelValue(parts[1], 80), State: normalizeState(parts[2]),
			JobName: realJobName, RealJobName: realJobName, NodeList: sanitizeLabelValue(parts[4], 200),
		}
	}
	return jobs, bad, scanner.Err()
}

func procPath(pid int, name string) string {
	return filepath.Join(procRoot, strconv.Itoa(pid), name)
}

func procOwnerUID(pid int) (int, bool) {
	info, err := os.Stat(filepath.Join(procRoot, strconv.Itoa(pid)))
	if err != nil {
		return -1, false
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return -1, false
	}
	return int(stat.Uid), true
}

var defaultSystemUsers = newSet(
	"root", "daemon", "bin", "sys", "sync", "games", "man", "lp", "mail", "news", "uucp",
	"proxy", "www-data", "backup", "list", "irc", "gnats", "nobody", "systemd-network",
	"systemd-resolve", "messagebus", "syslog", "_apt", "tss", "uuidd", "tcpdump", "sshd",
	"munge", "slurm", "slurmctld", "slurmdbd", "ntp", "chrony",
)

func loginDefsUIDRange(path string) (min, max int) {
	min, max = 1000, int(^uint(0)>>1)
	f, err := os.Open(path)
	if err != nil {
		return min, max
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(strings.SplitN(scanner.Text(), "#", 2)[0])
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		value, err := strconv.Atoi(fields[1])
		if err != nil || value < 0 {
			continue
		}
		switch fields[0] {
		case "UID_MIN":
			min = value
		case "UID_MAX":
			max = value
		}
	}
	return min, max
}

func newProcUIDFilter(cfg config.SlurmProgramConfig) procUIDFilter {
	min, max := loginDefsUIDRange("/etc/login.defs")
	if cfg.FallbackUIDMin > 0 {
		min = cfg.FallbackUIDMin
	}
	if cfg.FallbackUIDMax > 0 {
		max = cfg.FallbackUIDMax
	}
	filter := procUIDFilter{
		min:          min,
		max:          max,
		excludeUIDs:  make(map[int]struct{}, len(cfg.ExcludeUIDs)),
		excludeUsers: make(stringSet),
		systemUIDs:   make(map[int]struct{}),
	}
	for _, uid := range cfg.ExcludeUIDs {
		if uid >= 0 {
			filter.excludeUIDs[uid] = struct{}{}
		}
	}
	for _, name := range cfg.ExcludeUsers {
		name = strings.ToLower(strings.TrimSpace(name))
		if name != "" {
			filter.excludeUsers[name] = struct{}{}
		}
	}

	// Loading the local passwd map is only used to identify known system
	// accounts and configured names. A UID in the ordinary-user range remains
	// eligible even when NSS cannot resolve it locally.
	passwdOnce.Do(loadPasswd)
	for uid, name := range passwdByUID {
		name = strings.ToLower(strings.TrimSpace(name))
		if defaultSystemUsers.has(name) || hasString(filter.excludeUsers, name) || uid < filter.min {
			filter.systemUIDs[uid] = struct{}{}
		}
	}
	for _, name := range cfg.ExcludeUsers {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if entry, err := osuser.Lookup(name); err == nil {
			if uid, err := strconv.Atoi(entry.Uid); err == nil && uid >= 0 {
				filter.excludeUIDs[uid] = struct{}{}
			}
		}
	}
	return filter
}

func (f procUIDFilter) allows(uid int) bool {
	if uid < f.min || uid > f.max {
		return false
	}
	if _, excluded := f.excludeUIDs[uid]; excluded {
		return false
	}
	if _, system := f.systemUIDs[uid]; system {
		return false
	}
	if name := strings.ToLower(uidToUser(uid)); name != "" {
		if defaultSystemUsers.has(name) || hasString(f.excludeUsers, name) {
			return false
		}
	}
	return true
}

func readBytes(path string, maxBytes int) []byte {
	if readPathHook != nil {
		readPathHook(path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)))
	if err != nil {
		return nil
	}
	return b
}

func readText(path string, maxBytes int) string {
	return string(readBytes(path, maxBytes))
}

func parseEnvBlob(data []byte) map[string]string {
	env := make(map[string]string)
	if len(data) == 0 {
		return env
	}
	var parts [][]byte
	if bytes.Contains(data, []byte{0}) {
		parts = bytes.Split(data, []byte{0})
	} else {
		parts = bytes.Split(data, []byte{'\n'})
	}
	for _, item := range parts {
		if len(item) == 0 {
			continue
		}
		i := bytes.IndexByte(item, '=')
		if i < 0 {
			continue
		}
		k := strings.TrimSpace(string(item[:i]))
		v := strings.TrimSpace(string(item[i+1:]))
		if k != "" {
			env[k] = v
		}
	}
	return env
}

func readProcEnv(pid int) map[string]string {
	return parseEnvBlob(readBytes(procPath(pid, "environ"), 1024*1024))
}

func envToJobIDCandidates(env map[string]string) []string {
	var ids []string
	arrayJob := strings.TrimSpace(env["SLURM_ARRAY_JOB_ID"])
	arrayTask := strings.TrimSpace(env["SLURM_ARRAY_TASK_ID"])
	digits := regexp.MustCompile(`^[0-9]+$`)
	if digits.MatchString(arrayJob) && digits.MatchString(arrayTask) {
		ids = append(ids, arrayJob+"_"+arrayTask)
	}
	for _, k := range []string{"SLURM_JOB_ID", "SLURM_JOBID", "SLURM_ARRAY_JOB_ID"} {
		v := strings.TrimSpace(env[k])
		if validJobIDRE.MatchString(v) {
			ids = append(ids, cleanJobID(v))
		}
	}
	return uniquePreserveOrder(ids)
}

func readCmdline(pid int) []string {
	data := readBytes(procPath(pid, "cmdline"), 1024*1024)
	if len(data) == 0 {
		return nil
	}
	parts := bytes.Split(data, []byte{0})
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if len(p) > 0 {
			out = append(out, string(p))
		}
	}
	return out
}

func parseStatus(pid int) (uid, ppid int, comm string) {
	uid, ppid = -1, 0
	text := readText(procPath(pid, "status"), 65536)
	for _, line := range strings.Split(text, "\n") {
		switch {
		case strings.HasPrefix(line, "Name:"):
			comm = strings.TrimSpace(strings.TrimPrefix(line, "Name:"))
		case strings.HasPrefix(line, "Uid:"):
			fields := strings.Fields(strings.TrimPrefix(line, "Uid:"))
			if len(fields) > 0 {
				if n, err := strconv.Atoi(fields[0]); err == nil {
					uid = n
				}
			}
		case strings.HasPrefix(line, "PPid:"):
			fields := strings.Fields(strings.TrimPrefix(line, "PPid:"))
			if len(fields) > 0 {
				if n, err := strconv.Atoi(fields[0]); err == nil {
					ppid = n
				}
			}
		}
	}
	return
}

var (
	passwdOnce  sync.Once
	passwdByUID map[int]string
)

func loadPasswd() {
	passwdByUID = make(map[int]string)
	f, err := os.Open("/etc/passwd")
	if err != nil {
		return
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		parts := strings.Split(s.Text(), ":")
		if len(parts) < 3 {
			continue
		}
		uid, err := strconv.Atoi(parts[2])
		if err == nil {
			passwdByUID[uid] = parts[0]
		}
	}
}

func uidToUser(uid int) string {
	if uid < 0 {
		return ""
	}
	passwdOnce.Do(loadPasswd)
	if name, ok := passwdByUID[uid]; ok {
		return name
	}
	return strconv.Itoa(uid)
}

func readLink(path string) string {
	v, err := os.Readlink(path)
	if err != nil {
		return ""
	}
	return v
}

func readExePath(pid int) string { return readLink(procPath(pid, "exe")) }
func readCwdPath(pid int) string { return readLink(procPath(pid, "cwd")) }

func uniquePreserveOrder(items []string) []string {
	out := make([]string, 0, len(items))
	seen := make(stringSet)
	for _, x := range items {
		if x == "" {
			continue
		}
		x = cleanJobID(x)
		if x != "" && !seen.has(x) {
			out = append(out, x)
			seen[x] = struct{}{}
		}
	}
	return out
}

var jobIDTextPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?:^|[/\s])job_([0-9]+(?:_[0-9]+)?)(?:$|[/\s.:])`),
	regexp.MustCompile(`/var/spool/slurmd/job([0-9]+)/`),
	regexp.MustCompile(`\bslurmstepd[_-]([0-9]+(?:_[0-9]+)?)(?:\.[0-9]+)?\b`),
	regexp.MustCompile(`\b[Jj]ob[Ii]d[=:]([0-9]+(?:_[0-9]+)?)\b`),
}

func parseJobIDsFromText(text string) []string {
	if text == "" {
		return nil
	}
	var ids []string
	for _, re := range jobIDTextPatterns {
		for _, m := range re.FindAllStringSubmatch(text, -1) {
			if len(m) > 1 {
				ids = append(ids, m[1])
			}
		}
	}
	return uniquePreserveOrder(ids)
}

func makeExactBaseMaps(jobs map[string]*JobInfo) (stringSet, map[string][]string, map[string][]string) {
	exact := make(stringSet)
	baseMap := make(map[string][]string)
	userJobs := make(map[string][]string)
	for jid, info := range jobs {
		exact[jid] = struct{}{}
		baseMap[jobIDBase(jid)] = append(baseMap[jobIDBase(jid)], jid)
		userJobs[info.User] = append(userJobs[info.User], jid)
	}
	return exact, baseMap, userJobs
}

func basicMatchJobID(candidate string, exact stringSet, baseMap map[string][]string) string {
	c := cleanJobID(candidate)
	if exact.has(c) {
		return c
	}
	arr := baseMap[jobIDBase(c)]
	if len(arr) == 1 {
		return arr[0]
	}
	return ""
}

func buildLocalJobIDMap(exact stringSet, baseMap map[string][]string) map[string]string {
	localMap := make(map[string]string)
	dirs, _ := filepath.Glob("/var/spool/slurmd/job[0-9]*")
	re := regexp.MustCompile(`/job([0-9]+)$`)
	for _, d := range dirs {
		m := re.FindStringSubmatch(d)
		if len(m) < 2 {
			continue
		}
		localID := m[1]
		env := parseEnvBlob(readBytes(filepath.Join(d, "environment"), 1024*1024))
		for _, c := range envToJobIDCandidates(env) {
			if matched := basicMatchJobID(c, exact, baseMap); matched != "" {
				localMap[localID] = matched
				break
			}
		}
	}
	return localMap
}

func buildJobMatcher(jobs map[string]*JobInfo) (func(string) string, map[string][]string, map[string]string) {
	exact, baseMap, userJobs := makeExactBaseMaps(jobs)
	localMap := buildLocalJobIDMap(exact, baseMap)
	match := func(candidate string) string {
		c := cleanJobID(candidate)
		if v, ok := localMap[c]; ok {
			return v
		}
		return basicMatchJobID(c, exact, baseMap)
	}
	return match, userJobs, localMap
}

func localJobIDMatcher(candidate string) string {
	jobID := cleanJobID(candidate)
	if validJobIDRE.MatchString(jobID) {
		return jobID
	}
	return ""
}

func compileCgroupJobIDPatterns(patterns []string) []*regexp.Regexp {
	compiled := make([]*regexp.Regexp, 0, len(patterns))
	for _, pattern := range patterns {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}
		re, err := regexp.Compile(pattern)
		if err == nil {
			compiled = append(compiled, re)
		}
	}
	return compiled
}

func parseCgroupJobIDs(text string, patterns []*regexp.Regexp) []string {
	ids := parseJobIDsFromText(text)
	for _, re := range patterns {
		for _, match := range re.FindAllStringSubmatch(text, -1) {
			if len(match) > 1 {
				ids = append(ids, match[1])
			}
		}
	}
	return uniquePreserveOrder(ids)
}

var (
	defaultCgroupRoots = []string{
		"/sys/fs/cgroup/system.slice/slurmstepd.scope",
		"/sys/fs/cgroup/slurm",
		"/sys/fs/cgroup",
	}
	defaultCgroupJobDirPatterns = []string{
		`job_([0-9]+)`,
		`job([0-9]+)`,
		`slurmstepd.*job_([0-9]+)`,
	}
	defaultCgroupProcFilePatterns = []string{
		"step_*/user/task_*/cgroup.procs",
		"step_*/cgroup.procs",
		"cgroup.procs",
		"tasks",
	}
)

func pathDepth(root, path string) int {
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." {
		return 0
	}
	return len(strings.Split(rel, string(os.PathSeparator)))
}

func ensureDiscoveredJob(jobs map[string]*discoveredJob, jobID string) *discoveredJob {
	if jobs[jobID] == nil {
		jobs[jobID] = &discoveredJob{pids: make(map[int]bool)}
	}
	return jobs[jobID]
}

func addDiscoveredPID(job *discoveredJob, pid int) {
	if job == nil || pid <= 0 || job.pids[pid] {
		return
	}
	job.pids[pid] = true
	job.pidOrder = append(job.pidOrder, pid)
}

func readPIDFile(path string) []int {
	data := readBytes(path, 4*1024*1024)
	if len(data) == 0 {
		return nil
	}
	var out []int
	for _, field := range strings.Fields(string(data)) {
		pid, err := strconv.Atoi(field)
		if err == nil && pid > 0 {
			out = append(out, pid)
		}
	}
	return out
}

func readPIDsFromPatterns(root string, patterns []string) []int {
	seen := make(map[int]bool)
	var out []int
	for _, pattern := range patterns {
		matches, _ := filepath.Glob(filepath.Join(root, pattern))
		for _, path := range matches {
			for _, pid := range readPIDFile(path) {
				if !seen[pid] {
					seen[pid] = true
					out = append(out, pid)
				}
			}
		}
	}
	return out
}

func cgroupJobIDFromPath(path string, patterns []*regexp.Regexp) string {
	for _, re := range patterns {
		matches := re.FindStringSubmatch(path)
		if len(matches) > 1 {
			jobID := cleanJobID(matches[1])
			if validJobIDRE.MatchString(jobID) {
				return jobID
			}
		}
	}
	return ""
}

func discoverCgroupJobs(ctx context.Context, roots []string, maxDepth int, jobPatterns []*regexp.Regexp, procPatterns []string) map[string]*discoveredJob {
	jobs := make(map[string]*discoveredJob)
	for _, root := range roots {
		root = strings.TrimSpace(root)
		if root == "" {
			continue
		}
		_ = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
			if err != nil || entry == nil || !entry.IsDir() {
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			if maxDepth > 0 && pathDepth(root, path) > maxDepth {
				return filepath.SkipDir
			}
			jobID := cgroupJobIDFromPath(path, jobPatterns)
			if jobID == "" {
				return nil
			}
			pids := readPIDsFromPatterns(path, procPatterns)
			if len(pids) == 0 {
				return nil
			}
			job := ensureDiscoveredJob(jobs, jobID)
			for _, pid := range pids {
				addDiscoveredPID(job, pid)
			}
			return nil
		})
		if ctx.Err() != nil {
			return jobs
		}
	}
	return jobs
}

func buildLocalJobs(procs map[int]*ProcInfo) map[string]*JobInfo {
	jobs := make(map[string]*JobInfo)
	pids := make([]int, 0, len(procs))
	for pid := range procs {
		pids = append(pids, pid)
	}
	sort.Ints(pids)
	for _, pid := range pids {
		proc := procs[pid]
		if proc == nil {
			continue
		}
		jobID := cleanJobID(proc.AssignedJobID)
		if !validJobIDRE.MatchString(jobID) {
			continue
		}
		info := jobs[jobID]
		if info == nil {
			info = &JobInfo{
				JobID:       jobID,
				User:        "unknown",
				State:       "RUNNING",
				JobName:     "unknown",
				RealJobName: "",
			}
			jobs[jobID] = info
		}
		if info.User == "unknown" && proc.User != "" {
			info.User = sanitizeLabelValue(proc.User, 80)
		}
	}
	return jobs
}

func readProcMetadata(pid int, assigned string, matchJobID func(string) string, cgroupEnabled bool, cgroupJobIDPatterns []*regexp.Regexp) (*ProcInfo, []string, stringSet) {
	uid, ppid, comm := parseStatus(pid)
	if uid < 0 {
		if owner, ok := procOwnerUIDFunc(pid); ok {
			uid = owner
		}
	}
	argv := readCmdline(pid)
	exePath := readExePath(pid)
	exeBase := ""
	if exePath != "" {
		exeBase = filepath.Base(exePath)
	}
	env := readProcEnv(pid)
	var ids []string
	if cgroupEnabled {
		ids = append(ids, parseCgroupJobIDs(readText(procPath(pid, "cgroup"), 256*1024), cgroupJobIDPatterns)...)
	}
	ids = append(ids, envToJobIDCandidates(env)...)
	ids = append(ids, parseJobIDsFromText(strings.Join(argv, " "))...)
	combined := append([]string{comm, exeBase}, argv...)
	ids = append(ids, parseJobIDsFromText(strings.Join(combined, " "))...)
	ids = uniquePreserveOrder(ids)

	extraJobIDs := make(stringSet)
	rawIDs := append([]string(nil), ids...)
	if assigned == "" {
		for _, x := range ids {
			if m := matchJobID(x); m != "" {
				assigned = m
				break
			}
			extraJobIDs[cleanJobID(x)] = struct{}{}
		}
	}
	return &ProcInfo{
		PID: pid, PPID: ppid, UID: uid, User: uidToUser(uid), Comm: comm, Argv: argv,
		ExePath: exePath, ExeBase: exeBase, CwdPath: readCwdPath(pid), Env: env,
		AssignedJobID: assigned, RawJobIDs: rawIDs,
	}, rawIDs, extraJobIDs
}

func (c *Collector) scanProcs(ctx context.Context, matchJobID func(string) string) (map[int]*ProcInfo, stringSet) {
	procs := make(map[int]*ProcInfo)
	extraJobIDs := make(stringSet)

	var selected map[int]string
	if c.cgroupEnabled {
		jobs := discoverCgroupJobs(ctx, c.cgroupRoots, c.cgroupMaxWalkDepth, c.cgroupJobIDPatterns, c.cgroupProcFilePatterns)
		if len(jobs) > 0 {
			selected = make(map[int]string)
			for jobID, job := range jobs {
				assigned := matchJobID(jobID)
				for _, pid := range job.pidOrder {
					if _, exists := selected[pid]; !exists {
						selected[pid] = assigned
					}
				}
			}
		}
	}

	if selected == nil {
		// The expensive /proc fallback is entered only when cgroup discovery
		// found no Job/PID at all. First stat the proc directory to obtain its
		// owner UID; only ordinary-user candidates get full metadata reads.
		entries, err := os.ReadDir(procRoot)
		if err != nil {
			return procs, extraJobIDs
		}
		uidFilter := c.procUIDFilter
		selected = make(map[int]string)
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return procs, extraJobIDs
			}
			if !entry.IsDir() {
				continue
			}
			pid, err := strconv.Atoi(entry.Name())
			if err != nil {
				continue
			}
			uid, ok := procOwnerUIDFunc(pid)
			if !ok || !uidFilter.allows(uid) {
				continue
			}
			selected[pid] = ""
		}
	}

	pids := make([]int, 0, len(selected))
	for pid := range selected {
		pids = append(pids, pid)
	}
	sort.Ints(pids)
	for _, pid := range pids {
		if err := ctx.Err(); err != nil {
			return procs, extraJobIDs
		}
		proc, _, extras := readProcMetadata(pid, selected[pid], matchJobID, c.cgroupEnabled, c.cgroupJobIDPatterns)
		procs[pid] = proc
		for jobID := range extras {
			extraJobIDs[jobID] = struct{}{}
		}
	}
	return procs, extraJobIDs
}

func baseName(x string) string {
	s := strings.TrimSpace(strings.Trim(strings.TrimSpace(x), `"'`))
	if s == "" {
		return ""
	}
	s = filepath.Base(s)
	s = regexp.MustCompile(`\s+\(deleted\)$`).ReplaceAllString(s, "")
	s = strings.TrimSpace(s)
	s = strings.TrimLeft(s, "-")
	return strings.ToLower(s)
}

func canonicalFromBase(base string) ProgramScore {
	b := baseName(base)
	if b == "" || slurmstepdDynamicRE.MatchString(b) || ignoreBases.has(b) {
		return ProgramScore{}
	}

	switch {
	case qeBases.has(b):
		return ProgramScore{"qe", 100}
	case wannier90RE.MatchString(b):
		return ProgramScore{"wannier90", 100}
	case gaussianLinkRE.MatchString(b):
		return ProgramScore{"gaussian", 100}
	case mt3dRE.MatchString(b):
		return ProgramScore{"mt3d", 100}
	case vaspRE.MatchString(b):
		return ProgramScore{"vasp", 100}
	case cp2kRE.MatchString(b):
		return ProgramScore{"cp2k", 100}
	case lammpsRE.MatchString(b):
		return ProgramScore{"lammps", 100}
	case openfoamRE.MatchString(b):
		return ProgramScore{"openfoam", 100}
	case flukaRE.MatchString(b):
		return ProgramScore{"fluka", 100}
	case namdRE.MatchString(b):
		return ProgramScore{"namd", 100}
	case gromacsRE.MatchString(b):
		return ProgramScore{"gromacs", 100}
	case amberRE.MatchString(b):
		return ProgramScore{"amber", 100}
	case vtmRE.MatchString(b):
		return ProgramScore{"vtm", 100}
	case xplorRE.MatchString(b):
		return ProgramScore{"xplor", 100}
	case openqminRE.MatchString(b):
		return ProgramScore{"openqmin", 100}
	case cadoNFSRE.MatchString(b):
		return ProgramScore{"cado-nfs", 100}
	case wrfRE.MatchString(b):
		return ProgramScore{"wrf", 100}
	case ansysRE.MatchString(b):
		return ProgramScore{"ansys", 100}
	case comsolRE.MatchString(b):
		return ProgramScore{"comsol", 100}
	case abaqusRE.MatchString(b):
		return ProgramScore{"abaqus", 100}
	case openmxRE.MatchString(b):
		return ProgramScore{"openmx", 100}
	case amrvacRE.MatchString(b):
		return ProgramScore{"amrvac", 110}
	case iconRE.MatchString(b):
		return ProgramScore{"icon", 110}
	case dqmcRE.MatchString(b):
		return ProgramScore{"dqmc", 110}
	case opencfdRE.MatchString(b):
		return ProgramScore{"opencfd", 110}
	case bismarkRE.MatchString(b):
		return ProgramScore{"bismark", 110}
	case wolframRE.MatchString(b):
		return ProgramScore{"mathematica", 110}
	case deconwolfRE.MatchString(b):
		return ProgramScore{"deconwolf", 110}
	case roaryMainRE.MatchString(b):
		return ProgramScore{"roary", 120}
	case roaryHelperRE.MatchString(b):
		return ProgramScore{"roary", 118}
	case prankRE.MatchString(b):
		return ProgramScore{"prank", 105}
	}

	for _, rule := range configuredRegexRules {
		if rule.re.MatchString(b) {
			return ProgramScore{rule.program, 110}
		}
	}

	if prog, ok := exactBaseMap[b]; ok {
		if domainPrograms.has(prog) {
			return ProgramScore{prog, 100}
		}
		if interpreterPrograms.has(prog) {
			return ProgramScore{prog, 60}
		}
		return ProgramScore{prog, 80}
	}
	if interpreterRE.MatchString(b) {
		return ProgramScore{"python", 60}
	}
	return ProgramScore{}
}

func anyBaseMatch(bases []string, fn func(string) bool) bool {
	for _, b := range bases {
		if fn(b) {
			return true
		}
	}
	return false
}

func containsAnyBase(bases []string, items ...string) bool {
	s := newSet(items...)
	for _, b := range bases {
		if s.has(b) {
			return true
		}
	}
	return false
}

func canonicalFromArgv(argv []string) ProgramScore {
	if len(argv) == 0 {
		return ProgramScore{}
	}
	joined := strings.ToLower(strings.Join(argv, " "))
	bases := make([]string, len(argv))
	for i, x := range argv {
		bases[i] = baseName(x)
	}
	driver := ""
	if len(bases) > 0 {
		driver = bases[0]
	}
	execBases := bases
	if !(wrapperBases.has(driver) || runtimeWrapperBases.has(driver) || interpreterRE.MatchString(driver)) {
		if len(bases) > 1 {
			execBases = bases[:1]
		}
	}
	primaryBases := bases
	if len(primaryBases) > 2 {
		primaryBases = primaryBases[:2]
	}

	if (strings.Contains(joined, "/deconwolf/") || strings.Contains(joined, "/builddir/dw")) && containsAnyBase(primaryBases, "dw", "deconwolf", "deconwolf-cli") {
		return ProgramScore{"deconwolf", 140}
	}
	if anyBaseMatch(execBases, opencfdRE.MatchString) {
		return ProgramScore{"opencfd", 135}
	}
	if anyBaseMatch(execBases, amrvacRE.MatchString) {
		return ProgramScore{"amrvac", 135}
	}
	if anyBaseMatch(execBases, iconRE.MatchString) {
		return ProgramScore{"icon", 130}
	}
	if anyBaseMatch(execBases, dqmcRE.MatchString) {
		return ProgramScore{"dqmc", 130}
	}
	if strings.Contains(joined, "/dqmc/") && containsAnyBase(primaryBases, "main", "a.out") {
		return ProgramScore{"dqmc", 128}
	}

	if anyBaseMatch(execBases, roaryMainRE.MatchString) {
		return ProgramScore{"roary", 150}
	}
	if anyBaseMatch(execBases, roaryHelperRE.MatchString) {
		return ProgramScore{"roary", 148}
	}
	if strings.Contains(joined, "/roary/bin/") && containsAnyBase(execBases,
		"roary", "roary.pl", "pan_genome_post_analysis", "protein_alignment_from_nucleotides", "parallel") {
		return ProgramScore{"roary", 146}
	}

	if anyBaseMatch(execBases, bismarkRE.MatchString) || (strings.Contains(joined, "/bismark/") && anyBaseMatch(execBases, func(b string) bool { return strings.HasPrefix(b, "bismark") })) {
		return ProgramScore{"bismark", 135}
	}
	if anyBaseMatch(execBases, wolframRE.MatchString) {
		return ProgramScore{"mathematica", 135}
	}
	if len(argv) > 0 && (strings.Contains(strings.ToLower(argv[0]), "/mathematica/") || strings.Contains(strings.ToLower(argv[0]), "/wolfram/")) {
		return ProgramScore{"mathematica", 132}
	}
	if strings.Contains(joined, "/hamers/") || strings.Contains(joined, "hamers/build-") || strings.Contains(joined, "/hamers/hamers/") {
		return ProgramScore{"hamers", 130}
	}
	if containsAnyBase(bases, "wannier90", "wannier90.x", "postw90", "postw90.x") || strings.Contains(joined, "/wannier90") || strings.Contains(joined, "wannier90-") {
		return ProgramScore{"wannier90", 125}
	}
	if containsAnyBase(bases, "scatt_gpu.exe", "scatt_gpu", "scatt.gpu", "gsplat", "splatfacto") {
		return ProgramScore{"gaussian_splatting", 125}
	}
	if strings.Contains(joined, "gaussian_splat") || strings.Contains(joined, "diff_gaussian_rasterization") || strings.Contains(joined, "/3dgs") {
		return ProgramScore{"gaussian_splatting", 120}
	}
	if containsAnyBase(bases, "halign", "halign-g1", "halign-g2", "halign_g1", "halign_g2", "mynuc1") || strings.Contains(joined, "/halign") {
		return ProgramScore{"halign", 125}
	}
	if containsAnyBase(bases, "corsair_rhybrid", "corsair") || strings.Contains(joined, "/corsair/") {
		return ProgramScore{"corsair", 125}
	}
	if containsAnyBase(bases, "codex") || strings.Contains(joined, "@openai/codex") {
		return ProgramScore{"codex", 120}
	}
	trimGaloreRE := regexp.MustCompile(`(?:^|[/\s])trim[_-]galore(?:$|[\s])`)
	if containsAnyBase(bases, "trim_galore", "trim-galore") || trimGaloreRE.MatchString(joined) {
		return ProgramScore{"trim_galore", 120}
	}
	if containsAnyBase(bases, "openqmin", "open-qmin") || strings.Contains(joined, "open-qmin") {
		return ProgramScore{"openqmin", 120}
	}
	if containsAnyBase(bases, "xplor", "xplor-nih") || strings.Contains(joined, "xplor-nih") {
		return ProgramScore{"xplor", 120}
	}
	if containsAnyBase(bases, "encoderapp", "decoderapp", "parcat", "streammergeapp") {
		return ProgramScore{"vtm", 120}
	}
	if strings.Contains(joined, "cfg-vtm") || strings.Contains(joined, "encoder_lowdelay_vtm") {
		return ProgramScore{"vtm", 115}
	}
	for _, b := range bases {
		if containsAnyBase([]string{b}, "prefetch", "fastq-dump", "fasterq-dump", "sam-dump") {
			return ProgramScore{b, 120}
		}
	}
	if containsAnyBase(bases, "vdb-config", "vdb-validate") {
		return ProgramScore{"sra-tools", 110}
	}
	if containsAnyBase(bases, "bbmap", "bbmap.sh", "align2.bbmap") || strings.Contains(joined, "align2.bbmap") {
		return ProgramScore{"bbmap", 120}
	}
	bbmapCurrentRE := regexp.MustCompile(`/bbmap-[0-9][^\s]*/current/`)
	align2RE := regexp.MustCompile(`\balign2\.bbmap\b`)
	if bbmapCurrentRE.MatchString(joined) && align2RE.MatchString(joined) {
		return ProgramScore{"bbmap", 120}
	}
	if containsAnyBase(bases, "bbduk.sh", "bbduk", "bbsplit.sh", "bbmerge.sh", "reformat.sh", "dedupe.sh", "clumpify.sh", "bbnorm.sh") {
		return ProgramScore{"bbtools", 110}
	}
	if bbmapCurrentRE.MatchString(joined) {
		return ProgramScore{"bbtools", 105}
	}
	gatkJarRE := regexp.MustCompile(`\bgatk-package-[^\s]*\.jar\b`)
	if strings.Contains(joined, "genomeanalysistk.jar") || gatkJarRE.MatchString(joined) {
		return ProgramScore{"gatk", 110}
	}
	if strings.Contains(joined, "picard.jar") || (strings.Contains(joined, "picard") && strings.Contains(joined, ".jar")) {
		return ProgramScore{"picard", 110}
	}
	if strings.Contains(joined, "trimmomatic") && strings.Contains(joined, ".jar") {
		return ProgramScore{"trimmomatic", 110}
	}
	if strings.Contains(joined, "cado-nfs") || anyBaseMatch(bases, func(b string) bool {
		return b == "las" || b == "polyselect" || strings.HasPrefix(b, "las_") || strings.HasPrefix(b, "las-")
	}) {
		return ProgramScore{"cado-nfs", 120}
	}
	if containsAnyBase(bases, "wrf.exe", "real.exe", "geogrid.exe", "ungrib.exe", "metgrid.exe") {
		return ProgramScore{"wrf", 120}
	}
	if anyBaseMatch(bases, func(b string) bool { return b == "fluent" || b == "cfx5solve" || strings.HasPrefix(b, "ansys") }) {
		return ProgramScore{"ansys", 120}
	}
	if containsAnyBase(bases, "comsol", "comsolbatch") {
		return ProgramScore{"comsol", 120}
	}
	if containsAnyBase(bases, "abaqus", "standard", "explicit") {
		return ProgramScore{"abaqus", 120}
	}
	if containsAnyBase(bases, "openmx", "openmx_mpi") {
		return ProgramScore{"openmx", 120}
	}
	if containsAnyBase(bases, "torchrun", "deepspeed", "accelerate") {
		return ProgramScore{"python", 90}
	}
	return ProgramScore{}
}

func normalizeGenericProgramName(value string) string {
	b := baseName(value)
	if b == "" || ignoreBases.has(b) || genericProgramDeny.has(b) || slurmstepdDynamicRE.MatchString(b) {
		return ""
	}
	for _, ext := range genericScriptExtensions {
		if strings.HasSuffix(b, ext) {
			return ""
		}
	}
	if strings.HasPrefix(b, "[") && strings.HasSuffix(b, "]") {
		return ""
	}
	if regexp.MustCompile(`^[0-9._-]+$`).MatchString(b) {
		return ""
	}
	b = regexp.MustCompile(`\.(?:exe|bin|out)$`).ReplaceAllString(b, "")
	b = regexp.MustCompile(`[^a-z0-9._+\-]+`).ReplaceAllString(b, "_")
	b = strings.Trim(b, "._-+")
	if len(b) < 2 {
		return ""
	}
	return sanitizeLabelValue(b, genericProgramMaxLen)
}

func genericProgramFromProc(proc *ProcInfo) ProgramScore {
	if !genericExecutableFallback {
		return ProgramScore{}
	}
	if prog := normalizeGenericProgramName(proc.ExeBase); prog != "" {
		return ProgramScore{prog, 35}
	}
	if len(proc.Argv) > 0 {
		a0 := proc.Argv[0]
		if strings.Contains(a0, "/") || strings.HasPrefix(a0, ".") {
			if prog := normalizeGenericProgramName(a0); prog != "" {
				return ProgramScore{prog, 30}
			}
		}
	}
	return ProgramScore{}
}

func extractScriptInfo(argv []string, program string) string {
	if len(argv) == 0 {
		return ""
	}
	prog0 := canonicalFromBase(argv[0]).Program
	if prog0 == "python" {
		for i := 1; i < len(argv); {
			a := argv[i]
			switch a {
			case "-u", "-B", "-O", "-OO", "-s", "-S", "-E", "-i", "-q":
				i++
				continue
			case "-m":
				if i+1 < len(argv) {
					return "module:" + sanitizeLabelValue(argv[i+1], 120)
				}
				return "module"
			case "-c":
				return "python:-c"
			}
			if strings.HasPrefix(a, "-") {
				i++
				continue
			}
			b := filepath.Base(a)
			if strings.HasSuffix(b, ".py") {
				return sanitizeLabelValue(b, 160)
			}
			if b != "" && !ignoreBases.has(strings.ToLower(b)) {
				return sanitizeLabelValue(b, 160)
			}
			i++
		}
		return ""
	}
	if prog0 == "r" || program == "r" {
		for i := 1; i < len(argv); i++ {
			a := argv[i]
			if strings.HasPrefix(a, "--file=") {
				return sanitizeLabelValue(filepath.Base(strings.SplitN(a, "=", 2)[1]), 160)
			}
			if a == "--file" && i+1 < len(argv) {
				return sanitizeLabelValue(filepath.Base(argv[i+1]), 160)
			}
			b := filepath.Base(a)
			if strings.HasSuffix(b, ".R") || strings.HasSuffix(b, ".r") {
				return sanitizeLabelValue(b, 160)
			}
		}
	}
	return ""
}

func classifyProc(proc *ProcInfo) ProgramScore {
	argv := proc.Argv
	contextWords := make([]string, 0, len(argv)+8)
	if proc.ExePath != "" {
		contextWords = append(contextWords, proc.ExePath)
	}
	contextWords = append(contextWords, argv...)
	if proc.CwdPath != "" {
		contextWords = append(contextWords, proc.CwdPath)
	}
	for _, key := range []string{"PWD", "SLURM_SUBMIT_DIR", "CONDA_PREFIX", "EBROOTDECONWOLF", "EBROOTMATHEMATICA"} {
		if v := proc.Env[key]; v != "" {
			contextWords = append(contextWords, v)
		}
	}
	best := canonicalFromArgv(contextWords)
	basesToCheck := []string{proc.ExeBase}
	if len(argv) > 0 {
		basesToCheck = append(basesToCheck, argv[0])
	}
	basesToCheck = append(basesToCheck, proc.Comm)
	for _, b := range basesToCheck {
		s := canonicalFromBase(b)
		if s.Priority > best.Priority {
			best = s
		}
	}
	argv0 := ""
	if len(argv) > 0 {
		argv0 = baseName(argv[0])
	}
	if wrapperBases.has(argv0) || runtimeWrapperBases.has(argv0) || interpreterRE.MatchString(argv0) {
		for _, a := range argv[1:] {
			s := canonicalFromBase(a)
			if domainPrograms.has(s.Program) && s.Priority >= best.Priority {
				best = s
			}
		}
	}
	if best.Program == "" {
		best = genericProgramFromProc(proc)
	}
	return best
}

func isRelevantUserProc(proc *ProcInfo) bool {
	b0 := ""
	if len(proc.Argv) > 0 {
		b0 = baseName(proc.Argv[0])
	}
	for _, c := range []string{b0, baseName(proc.ExeBase), baseName(proc.Comm)} {
		if c != "" && !ignoreBases.has(c) {
			return true
		}
	}
	return classifyProc(proc).Program != ""
}

func propagateJobIDsByParent(procs map[int]*ProcInfo, jobs map[string]*JobInfo) {
	changed := true
	for rounds := 0; changed && rounds < 12; rounds++ {
		changed = false
		for _, p := range procs {
			if p.AssignedJobID != "" {
				continue
			}
			parent := procs[p.PPID]
			if parent == nil {
				continue
			}
			jid := parent.AssignedJobID
			info := jobs[jid]
			if jid == "" || info == nil {
				continue
			}
			if p.User == info.User {
				p.AssignedJobID = jid
				changed = true
			}
		}
	}
}

func procHasRealProgram(proc *ProcInfo) bool { return classifyProc(proc).Program != "" }

func attachFallbackProcesses(procs map[int]*ProcInfo, jobs map[string]*JobInfo, userJobs map[string][]string) {
	for _, p := range procs {
		if p.AssignedJobID != "" || p.User == "" {
			continue
		}
		arr := userJobs[p.User]
		if len(arr) == 1 && isRelevantUserProc(p) {
			p.AssignedJobID = arr[0]
		}
	}
	propagateJobIDsByParent(procs, jobs)
	if !userUnknownJobProcFallback {
		return
	}
	jobToProcs := make(map[string][]*ProcInfo)
	for _, p := range procs {
		if jobs[p.AssignedJobID] != nil {
			jobToProcs[p.AssignedJobID] = append(jobToProcs[p.AssignedJobID], p)
		}
	}
	unknownJobsByUser := make(map[string][]string)
	for jid, info := range jobs {
		hasProgram := false
		for _, p := range jobToProcs[jid] {
			if procHasRealProgram(p) {
				hasProgram = true
				break
			}
		}
		if !hasProgram {
			unknownJobsByUser[info.User] = append(unknownJobsByUser[info.User], jid)
		}
	}
	unassignedByUser := make(map[string][]*ProcInfo)
	for _, p := range procs {
		if p.AssignedJobID != "" || p.User == "" || !isRelevantUserProc(p) || !procHasRealProgram(p) {
			continue
		}
		unassignedByUser[p.User] = append(unassignedByUser[p.User], p)
	}
	for user, jids := range unknownJobsByUser {
		arr := unassignedByUser[user]
		if len(jids) == 1 && len(arr) > 0 {
			for _, p := range arr {
				p.AssignedJobID = jids[0]
			}
		}
	}
	propagateJobIDsByParent(procs, jobs)
}

var scontrolKeyRE = regexp.MustCompile(`(?:^|\s)([A-Za-z][A-Za-z0-9_]*)=`)

func parseScontrolOneline(out string) map[string]string {
	data := make(map[string]string)
	out = strings.TrimSpace(out)
	if out == "" {
		return data
	}
	line := strings.TrimSpace(strings.SplitN(out, "\n", 2)[0])
	matches := scontrolKeyRE.FindAllStringSubmatchIndex(line, -1)
	for i, m := range matches {
		if len(m) < 4 {
			continue
		}
		key := line[m[2]:m[3]]
		start := m[1]
		end := len(line)
		if i+1 < len(matches) {
			end = matches[i+1][0]
		}
		data[key] = strings.TrimSpace(line[start:end])
	}
	return data
}

func sortedJobIDs(jobs map[string]*JobInfo) []string {
	ids := make([]string, 0, len(jobs))
	for jid := range jobs {
		ids = append(ids, jid)
	}
	sort.Strings(ids)
	return ids
}

func getScontrolJobDetails(ctx context.Context, jobs map[string]*JobInfo, schedulerEnabled bool) map[string]map[string]string {
	details := make(map[string]map[string]string)
	if !schedulerEnabled || !scontrolJobFallback {
		return details
	}
	for _, jid := range sortedJobIDs(jobs) {
		rc, out, _ := commandRunner(ctx, []string{scontrolBin, "-o", "show", "job", jid}, cmdTimeout)
		if rc != 0 || strings.TrimSpace(out) == "" {
			base := jobIDBase(jid)
			if base != jid {
				rc, out, _ = commandRunner(ctx, []string{scontrolBin, "-o", "show", "job", base}, cmdTimeout)
			}
		}
		if rc == 0 && strings.TrimSpace(out) != "" {
			details[jid] = parseScontrolOneline(out)
		}
	}
	return details
}

func applyScontrolJobNames(jobs map[string]*JobInfo, details map[string]map[string]string) {
	for jid, info := range jobs {
		detail := details[jid]
		name := ""
		if detail != nil {
			name = detail["JobName"]
			if name == "" {
				name = detail["Name"]
			}
		}
		name = sanitizeLabelValue(name, 160)
		if name != "" && name != "(null)" && name != "None" && name != "null" && name != "N/A" {
			info.JobName = name
			info.RealJobName = name
		} else if info.JobName == "" {
			info.JobName = "unnamed"
		}
	}
}

func shellSplit(s string) ([]string, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "(null)" || s == "None" || s == "null" || s == "N/A" {
		return nil, nil
	}
	var out []string
	var buf strings.Builder
	var quote rune
	escaped := false
	started := false
	flush := func() {
		if started || buf.Len() > 0 {
			out = append(out, buf.String())
			buf.Reset()
			started = false
		}
	}
	for _, r := range s {
		if escaped {
			buf.WriteRune(r)
			escaped = false
			started = true
			continue
		}
		if r == '\\' && quote != '\'' {
			escaped = true
			started = true
			continue
		}
		if quote != 0 {
			if r == quote {
				quote = 0
			} else {
				buf.WriteRune(r)
			}
			started = true
			continue
		}
		if r == '\'' || r == '"' {
			quote = r
			started = true
			continue
		}
		if r == ' ' || r == '\t' || r == '\n' || r == '\r' {
			flush()
			continue
		}
		buf.WriteRune(r)
		started = true
	}
	if escaped {
		buf.WriteRune('\\')
	}
	if quote != 0 {
		return nil, fmt.Errorf("unclosed quote")
	}
	flush()
	return out, nil
}

func splitCommandWords(s string) []string {
	words, err := shellSplit(s)
	if err == nil {
		var out []string
		for _, x := range words {
			if x != "" {
				out = append(out, x)
			}
		}
		return out
	}
	return strings.Fields(s)
}

func classifyWords(words []string) ProgramScore {
	if len(words) == 0 {
		return ProgramScore{}
	}
	best := canonicalFromArgv(words)
	for _, w := range words {
		s := canonicalFromBase(w)
		if s.Program != "" && s.Priority > best.Priority {
			best = s
		}
	}
	return best
}

func stripShellLineComment(line string) string {
	var out strings.Builder
	var quote rune
	escaped := false
	for _, ch := range line {
		if escaped {
			out.WriteRune(ch)
			escaped = false
			continue
		}
		if ch == '\\' {
			out.WriteRune(ch)
			escaped = true
			continue
		}
		if quote != 0 {
			out.WriteRune(ch)
			if ch == quote {
				quote = 0
			}
			continue
		}
		if ch == '\'' || ch == '"' {
			quote = ch
			out.WriteRune(ch)
			continue
		}
		if ch == '#' {
			break
		}
		out.WriteRune(ch)
	}
	return strings.TrimSpace(out.String())
}

func splitShellSegments(line string) []string {
	var out []string
	var buf strings.Builder
	var quote byte
	escaped := false
	flush := func() {
		part := strings.TrimSpace(buf.String())
		if part != "" {
			out = append(out, part)
		}
		buf.Reset()
	}
	for i := 0; i < len(line); {
		ch := line[i]
		if escaped {
			buf.WriteByte(ch)
			escaped = false
			i++
			continue
		}
		if ch == '\\' {
			buf.WriteByte(ch)
			escaped = true
			i++
			continue
		}
		if quote != 0 {
			buf.WriteByte(ch)
			if ch == quote {
				quote = 0
			}
			i++
			continue
		}
		if ch == '\'' || ch == '"' {
			quote = ch
			buf.WriteByte(ch)
			i++
			continue
		}
		if i+1 < len(line) && (line[i:i+2] == "&&" || line[i:i+2] == "||") {
			flush()
			i += 2
			continue
		}
		if ch == ';' || ch == '|' {
			flush()
			i++
			continue
		}
		buf.WriteByte(ch)
		i++
	}
	flush()
	return out
}

var leadingAssignmentRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*=.*`)

func scriptCandidateLines(content string) [][]string {
	if content == "" {
		return nil
	}
	var joined []string
	var buf string
	for _, raw := range strings.Split(content, "\n") {
		line := strings.TrimSpace(stripShellLineComment(raw))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasSuffix(line, "\\") {
			buf += strings.TrimSuffix(line, "\\") + " "
			continue
		}
		line = strings.TrimSpace(buf + line)
		buf = ""
		if line != "" {
			joined = append(joined, splitShellSegments(line)...)
		}
	}
	if strings.TrimSpace(buf) != "" {
		joined = append(joined, splitShellSegments(strings.TrimSpace(buf))...)
	}
	skipFirst := newSet("module", "ml", "source", ".", "cd", "export", "unset", "ulimit", "umask", "echo", "printf", "date", "hostname", "pwd", "mkdir", "rm", "cp", "mv", "conda", "mamba", "micromamba", "spack", "eval", "set")
	var out [][]string
	for _, line := range joined {
		words := splitCommandWords(line)
		for len(words) > 0 && leadingAssignmentRE.MatchString(words[0]) {
			words = words[1:]
		}
		if len(words) == 0 || skipFirst.has(baseName(words[0])) {
			continue
		}
		out = append(out, words)
	}
	return out
}

func inferProgramFromScript(path string) ProgramScore {
	if !sbatchScriptScan {
		return ProgramScore{}
	}
	p := strings.TrimSpace(path)
	if p == "" || p == "(null)" || p == "None" || p == "null" || p == "N/A" {
		return ProgramScore{}
	}
	st, err := os.Stat(p)
	if err != nil || !st.Mode().IsRegular() || st.Size() > int64(maxScriptScanBytes) {
		return ProgramScore{}
	}
	content := readText(p, maxScriptScanBytes)
	best := ProgramScore{}
	for _, words := range scriptCandidateLines(content) {
		s := classifyWords(words)
		if s.Program != "" && s.Priority > best.Priority {
			best = s
		}
	}
	return best
}

func inferProgramFromProcessScripts(plist []*ProcInfo) ProgramScore {
	best := ProgramScore{}
	seen := make(stringSet)
	for _, p := range plist {
		for _, arg := range p.Argv[1:] {
			path := strings.TrimSpace(arg)
			if path == "" || strings.HasPrefix(path, "-") || seen.has(path) {
				continue
			}
			base := filepath.Base(path)
			if !(strings.HasSuffix(path, ".sh") || strings.HasSuffix(path, ".bash") || strings.HasSuffix(path, ".csh") || strings.HasSuffix(path, ".tcsh") || base == "slurm_script") {
				continue
			}
			seen[path] = struct{}{}
			s := inferProgramFromScript(path)
			if s.Program != "" && s.Priority > best.Priority {
				best = s
			}
		}
	}
	return best
}

type MetadataInference struct {
	Program  string
	Source   string
	Priority int
}

var pathPartRE = regexp.MustCompile(`[/\s:_-]+`)

func inferProgramFromJobMetadata(jid string, info *JobInfo, detail map[string]string) *MetadataInference {
	if detail == nil {
		detail = map[string]string{}
	}
	best := ProgramScore{}
	source := ""
	command := detail["Command"]
	if s := inferProgramFromScript(command); s.Program != "" && s.Priority > best.Priority {
		best, source = s, "batch_script"
	}
	fields := [][2]string{
		{"Command", command}, {"SubmitLine", detail["SubmitLine"]},
		{"JobName", firstNonEmpty(detail["JobName"], detail["Name"], info.RealJobName)},
		{"WorkDir", detail["WorkDir"]}, {"StdOut", detail["StdOut"]}, {"StdErr", detail["StdErr"]},
	}
	for _, field := range fields {
		words := splitCommandWords(field[1])
		if len(words) == 0 {
			continue
		}
		if field[0] == "Command" {
			if s := inferProgramFromScript(field[1]); s.Program != "" && s.Priority > best.Priority {
				best, source = s, "batch_script"
			}
		}
		if s := classifyWords(words); s.Program != "" && s.Priority > best.Priority {
			best, source = s, "scontrol_metadata"
		}
		for _, w := range words {
			for _, part := range pathPartRE.Split(w, -1) {
				s := canonicalFromBase(part)
				if domainPrograms.has(s.Program) && s.Priority > best.Priority {
					best, source = s, "scontrol_metadata"
				}
			}
		}
	}
	if best.Program == "" {
		return nil
	}
	if source == "" {
		source = "scontrol_metadata"
	}
	return &MetadataInference{Program: best.Program, Source: source, Priority: best.Priority}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func safeCacheName(cluster, jobID string) string {
	s := cluster + "_" + cleanJobID(jobID)
	return regexp.MustCompile(`[^A-Za-z0-9_.-]+`).ReplaceAllString(s, "_")
}

func cacheFileForJob(cluster, jobID string) string {
	return filepath.Join(programCacheDir, safeCacheName(cluster, jobID)+".json")
}

func readProgramCache(cluster, jobID string) *CacheEntry {
	if !crossNodeProgramCache {
		return nil
	}
	path := cacheFileForJob(cluster, jobID)
	st, err := os.Stat(path)
	if err != nil || time.Since(st.ModTime()) > time.Duration(programCacheTTLSeconds)*time.Second {
		return nil
	}
	var data struct {
		Program   string `json:"program"`
		Processes int    `json:"processes"`
		Node      string `json:"node"`
		Timestamp int64  `json:"timestamp"`
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	if err := json.NewDecoder(f).Decode(&data); err != nil || data.Program == "" || data.Program == "other" || data.Program == "unknown" {
		return nil
	}
	return &CacheEntry{Program: sanitizeLabelValue(data.Program, 120), Processes: data.Processes, SourceNode: sanitizeLabelValue(data.Node, 120), Timestamp: data.Timestamp}
}

func readProgramCacheForJobs(cluster string, jobs map[string]*JobInfo) map[string]*CacheEntry {
	out := make(map[string]*CacheEntry)
	for jid := range jobs {
		if e := readProgramCache(cluster, jid); e != nil {
			out[jid] = e
		}
	}
	return out
}

func writeProgramCache(cluster, node string, results map[string]*JobResult) {
	if !crossNodeProgramCache {
		return
	}
	if err := os.MkdirAll(programCacheDir, 0755); err != nil {
		return
	}
	now := time.Now().Unix()
	for jid, r := range results {
		if r.Source != "local_process" || r.Program == "" || r.Program == "other" || r.Program == "unknown" {
			continue
		}
		data := map[string]any{"cluster": cluster, "node": node, "jobid": jid, "program": r.Program, "processes": r.Processes, "timestamp": now}
		path := cacheFileForJob(cluster, jid)
		tmp, err := os.CreateTemp(programCacheDir, filepath.Base(path)+".*.tmp")
		if err != nil {
			continue
		}
		name := tmp.Name()
		encErr := json.NewEncoder(tmp).Encode(data)
		closeErr := tmp.Close()
		if encErr == nil && closeErr == nil {
			_ = os.Rename(name, path)
		} else {
			_ = os.Remove(name)
		}
	}
}

func procBaseCandidates(proc *ProcInfo) []string {
	var arr []string
	if len(proc.Argv) > 0 {
		arr = append(arr, baseName(proc.Argv[0]))
	}
	arr = append(arr, baseName(proc.ExePath), baseName(proc.ExeBase), baseName(proc.Comm))
	var out []string
	seen := make(stringSet)
	for _, x := range arr {
		if x != "" && !seen.has(x) {
			out = append(out, x)
			seen[x] = struct{}{}
		}
	}
	return out
}

func isIdleAllocation(plist []*ProcInfo) bool {
	if len(plist) == 0 {
		return false
	}
	sawKeepalive := false
	for _, p := range plist {
		if classifyProc(p).Program != "" {
			return false
		}
		bases := procBaseCandidates(p)
		if len(bases) == 0 {
			continue
		}
		recognized := false
		for _, b := range bases {
			if b == "sleep" || b == "tail" {
				sawKeepalive = true
				recognized = true
				continue
			}
			if ignoreBases.has(b) || slurmstepdDynamicRE.MatchString(b) {
				recognized = true
			}
		}
		if !recognized {
			return false
		}
	}
	return sawKeepalive
}

func isWrapperOnlyAllocation(plist []*ProcInfo) bool {
	if len(plist) == 0 {
		return false
	}
	for _, p := range plist {
		if classifyProc(p).Program != "" {
			return false
		}
		bases := procBaseCandidates(p)
		if len(bases) == 0 {
			continue
		}
		ok := false
		for _, b := range bases {
			if ignoreBases.has(b) || slurmstepdDynamicRE.MatchString(b) {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	return true
}

func jobsNeedingDetails(jobs map[string]*JobInfo, procs map[int]*ProcInfo, cache map[string]*CacheEntry) map[string]*JobInfo {
	jobToProcs := make(map[string][]*ProcInfo)
	for _, proc := range procs {
		if jobs[proc.AssignedJobID] != nil {
			jobToProcs[proc.AssignedJobID] = append(jobToProcs[proc.AssignedJobID], proc)
		}
	}
	needed := make(map[string]*JobInfo)
	for jid, info := range jobs {
		if cache[jid] != nil {
			continue
		}
		plist := jobToProcs[jid]
		recognized := false
		for _, proc := range plist {
			if classifyProc(proc).Program != "" {
				recognized = true
				break
			}
		}
		if recognized {
			continue
		}
		if inferProgramFromProcessScripts(plist).Program != "" {
			continue
		}
		if len(plist) > 0 && (isIdleAllocation(plist) || isWrapperOnlyAllocation(plist)) {
			continue
		}
		needed[jid] = info
	}
	return needed
}

func classifyJobs(jobs map[string]*JobInfo, procs map[int]*ProcInfo, details map[string]map[string]string, cache map[string]*CacheEntry) (map[string]*JobResult, int, int, int) {
	jobToProcs := make(map[string][]*ProcInfo)
	for _, p := range procs {
		if jobs[p.AssignedJobID] != nil {
			jobToProcs[p.AssignedJobID] = append(jobToProcs[p.AssignedJobID], p)
		}
	}
	results := make(map[string]*JobResult)
	localMatched, fallbackSqueue, otherFallback := 0, 0, 0
	for _, jid := range sortedJobIDs(jobs) {
		info := jobs[jid]
		plist := jobToProcs[jid]
		if len(plist) > 0 {
			localMatched++
		}
		cand := make(map[string]int)
		prios := make(map[string]int)
		scripts := make(map[string]int)
		for _, p := range plist {
			s := classifyProc(p)
			if s.Program != "" {
				cand[s.Program]++
				if s.Priority > prios[s.Program] {
					prios[s.Program] = s.Priority
				}
			}
		}
		program, source, processes := "", "", 0
		if len(cand) > 0 {
			keys := make([]string, 0, len(cand))
			for k := range cand {
				keys = append(keys, k)
			}
			sort.Slice(keys, func(i, j int) bool {
				a, b := keys[i], keys[j]
				if prios[a] != prios[b] {
					return prios[a] > prios[b]
				}
				if cand[a] != cand[b] {
					return cand[a] > cand[b]
				}
				return a < b
			})
			program, source, processes = keys[0], "local_process", len(plist)
		} else {
			procScript := inferProgramFromProcessScripts(plist)
			cacheEntry := cache[jid]
			meta := inferProgramFromJobMetadata(jid, info, details[jid])
			switch {
			case procScript.Program != "":
				program, source, processes = procScript.Program, "local_script", len(plist)
			case cacheEntry != nil:
				program, source = cacheEntry.Program, "remote_cache"
				if len(plist) > 0 {
					processes = len(plist)
				} else if remoteCacheCopyProcessCount {
					processes = cacheEntry.Processes
				}
			case meta != nil:
				program, source, processes = meta.Program, meta.Source, len(plist)
			case len(plist) > 0 && isIdleAllocation(plist):
				program, source, processes = "sleep", "sleep_only", len(plist)
			case len(plist) > 0 && isWrapperOnlyAllocation(plist):
				program, source, processes = "interactive_session", "wrapper_only", len(plist)
			default:
				program = "other"
				if len(plist) > 0 {
					source, processes = "other_fallback", len(plist)
					otherFallback++
				} else {
					source = "fallback_squeue"
					fallbackSqueue++
				}
			}
		}
		for _, p := range plist {
			if script := extractScriptInfo(p.Argv, program); script != "" {
				scripts[script]++
			}
		}
		scriptName := ""
		for name, count := range scripts {
			if scriptName == "" || count > scripts[scriptName] || (count == scripts[scriptName] && name < scriptName) {
				scriptName = name
			}
		}
		results[jid] = &JobResult{JobID: jid, User: info.User, State: info.State, JobName: info.JobName, Program: program, Script: scriptName, Source: source, Processes: processes}
	}
	return results, localMatched, fallbackSqueue, otherFallback
}

func atomicWrite(path, content string) error {
	dir := filepath.Dir(path)
	if dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(content); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

func cloneLabels(base map[string]string) map[string]string {
	out := make(map[string]string, len(base)+8)
	for k, v := range base {
		out[k] = v
	}
	return out
}

func renderSuccess(cluster, node string, jobs map[string]*JobInfo, badLines int, extraJobIDs stringSet, localJobIDMap map[string]string, results map[string]*JobResult, localMatched, fallbackSqueue, otherFallback int) string {
	var lines []string
	base := map[string]string{"cluster": cluster, "node": node}

	helpType(&lines, "slurm_real_program_local_collect_timestamp_seconds", "Collection timestamp.")
	emitMetric(&lines, "slurm_real_program_local_collect_timestamp_seconds", base, time.Now().Unix())
	helpType(&lines, "slurm_real_program_local_up", "1 if collector ran successfully, else 0.")
	emitMetric(&lines, "slurm_real_program_local_up", base, 1)
	helpType(&lines, "slurm_real_program_local_squeue_jobs_total", "Active jobs on this node from squeue.")
	emitMetric(&lines, "slurm_real_program_local_squeue_jobs_total", base, len(jobs))
	helpType(&lines, "slurm_real_program_local_job_count", "Compatibility metric: active jobs on this node from squeue.")
	emitMetric(&lines, "slurm_real_program_local_job_count", base, len(jobs))
	helpType(&lines, "slurm_real_program_local_jobs_with_local_process_total", "Active jobs on this node that matched at least one local process.")
	emitMetric(&lines, "slurm_real_program_local_jobs_with_local_process_total", base, localMatched)
	helpType(&lines, "slurm_real_program_local_fallback_squeue_jobs_total", "Jobs from squeue that did not match local /proc processes.")
	emitMetric(&lines, "slurm_real_program_local_fallback_squeue_jobs_total", base, fallbackSqueue)
	helpType(&lines, "slurm_real_program_local_other_fallback_jobs_total", "Jobs with local processes but no program rule matched.")
	emitMetric(&lines, "slurm_real_program_local_other_fallback_jobs_total", base, otherFallback)
	helpType(&lines, "slurm_real_program_local_extra_local_jobs_total", "Local job IDs found in /proc but not present in squeue baseline.")
	emitMetric(&lines, "slurm_real_program_local_extra_local_jobs_total", base, len(extraJobIDs))
	helpType(&lines, "slurm_real_program_local_local_jobid_map_total", "Local slurmd job IDs mapped to squeue job IDs.")
	emitMetric(&lines, "slurm_real_program_local_local_jobid_map_total", base, len(localJobIDMap))

	remoteCacheJobs, metadataJobs := 0, 0
	for _, r := range results {
		if r.Source == "remote_cache" {
			remoteCacheJobs++
		}
		if r.Source == "scontrol_metadata" || r.Source == "batch_script" || r.Source == "local_script" {
			metadataJobs++
		}
	}
	helpType(&lines, "slurm_real_program_local_remote_cache_jobs_total", "Jobs classified by cross-node cache from another node.")
	emitMetric(&lines, "slurm_real_program_local_remote_cache_jobs_total", base, remoteCacheJobs)
	helpType(&lines, "slurm_real_program_local_metadata_fallback_jobs_total", "Jobs classified by Slurm metadata or batch script fallback.")
	emitMetric(&lines, "slurm_real_program_local_metadata_fallback_jobs_total", base, metadataJobs)
	helpType(&lines, "slurm_real_program_local_squeue_parse_bad_lines_total", "Bad squeue output lines skipped by parser.")
	emitMetric(&lines, "slurm_real_program_local_squeue_parse_bad_lines_total", base, badLines)
	helpType(&lines, "slurm_real_program_local_scrape_success", "1 if scrape succeeded, else 0.")
	emitMetric(&lines, "slurm_real_program_local_scrape_success", base, 1)

	programJobs := make(map[metricKey]int)
	programProcs := make(map[metricKey]int)
	for _, r := range results {
		userLabel := r.User
		if !exportProgramUser {
			userLabel = "all"
		}
		k := metricKey{r.Program, userLabel, r.State}
		programJobs[k]++
		programProcs[k] += r.Processes
	}
	keys := make([]metricKey, 0, len(programJobs))
	for k := range programJobs {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Program != keys[j].Program {
			return keys[i].Program < keys[j].Program
		}
		if keys[i].User != keys[j].User {
			return keys[i].User < keys[j].User
		}
		return keys[i].State < keys[j].State
	})
	helpType(&lines, "slurm_real_program_local_program_jobs", "Number of jobs classified to a program on this node.")
	for _, k := range keys {
		labels := cloneLabels(base)
		labels["program"], labels["user"], labels["state"] = k.Program, k.User, k.State
		emitMetric(&lines, "slurm_real_program_local_program_jobs", labels, programJobs[k])
	}
	helpType(&lines, "slurm_real_program_local_program_processes", "Number of processes, main plus children, for jobs classified to a program on this node.")
	for _, k := range keys {
		labels := cloneLabels(base)
		labels["program"], labels["user"], labels["state"] = k.Program, k.User, k.State
		emitMetric(&lines, "slurm_real_program_local_program_processes", labels, programProcs[k])
	}

	helpType(&lines, "slurm_real_program_local_job_processes", "Processes, main plus children, for a job on this node.")
	helpType(&lines, "slurm_real_program_local_job_present", "Whether the job exists in squeue baseline on this node.")
	helpType(&lines, "slurm_real_program_local_job_info", "Compatibility metric, value is always 1 for a job on this node.")
	if exportPerJob {
		ids := make([]string, 0, len(results))
		for jid := range results {
			ids = append(ids, jid)
		}
		sort.Strings(ids)
		for _, jid := range ids {
			r := results[jid]
			labels := cloneLabels(base)
			labels["jobid"], labels["jobname"], labels["user"], labels["state"], labels["program"], labels["source"] = r.JobID, r.JobName, r.User, r.State, r.Program, r.Source
			emitMetric(&lines, "slurm_real_program_local_job_processes", labels, r.Processes)
			emitMetric(&lines, "slurm_real_program_local_job_present", labels, 1)
			emitMetric(&lines, "slurm_real_program_local_job_info", labels, 1)
		}
	}
	if exportScriptInfo {
		helpType(&lines, "slurm_real_program_local_job_script_info", "Detected script name for interpreter-based jobs. Value is always 1.")
		ids := make([]string, 0, len(results))
		for jid := range results {
			ids = append(ids, jid)
		}
		sort.Strings(ids)
		for _, jid := range ids {
			r := results[jid]
			if r.Script == "" {
				continue
			}
			labels := cloneLabels(base)
			labels["jobid"], labels["user"], labels["state"], labels["program"], labels["script"] = r.JobID, r.User, r.State, r.Program, r.Script
			emitMetric(&lines, "slurm_real_program_local_job_script_info", labels, 1)
		}
	}
	lines = append(lines, "")
	return strings.Join(lines, "\n")
}

func renderFailure(cluster, node string, err error) string {
	var lines []string
	base := map[string]string{"cluster": cluster, "node": node}
	helpType(&lines, "slurm_real_program_local_collect_timestamp_seconds", "Collection timestamp.")
	emitMetric(&lines, "slurm_real_program_local_collect_timestamp_seconds", base, time.Now().Unix())
	helpType(&lines, "slurm_real_program_local_up", "1 if collector ran successfully, else 0.")
	emitMetric(&lines, "slurm_real_program_local_up", base, 0)
	helpType(&lines, "slurm_real_program_local_scrape_success", "1 if scrape succeeded, else 0.")
	emitMetric(&lines, "slurm_real_program_local_scrape_success", base, 0)
	helpType(&lines, "slurm_real_program_local_error_info", "Last collector error. Value is always 1 when scrape failed.")
	labels := cloneLabels(base)
	labels["error"] = sanitizeLabelValue(err.Error(), 180)
	emitMetric(&lines, "slurm_real_program_local_error_info", labels, 1)
	lines = append(lines, "")
	return strings.Join(lines, "\n")
}

type Collector struct {
	nodeName               string
	schedulerEnabled       bool
	cgroupEnabled          bool
	cgroupRoots            []string
	cgroupMaxWalkDepth     int
	cgroupProcFilePatterns []string
	cgroupJobIDPatterns    []*regexp.Regexp
	procUIDFilter          procUIDFilter
	mu                     sync.Mutex
}

func New(cfg config.SlurmProgramConfig) *Collector {
	if cfg.Squeue != "" {
		squeueBin = cfg.Squeue
	}
	if cfg.Scontrol != "" {
		scontrolBin = cfg.Scontrol
	}
	if len(cfg.States) > 0 {
		activeStates = append([]string(nil), cfg.States...)
	}
	if len(cfg.Cgroup.Roots) == 0 {
		cfg.Cgroup.Roots = append([]string(nil), defaultCgroupRoots...)
	}
	if cfg.Cgroup.MaxWalkDepth <= 0 {
		cfg.Cgroup.MaxWalkDepth = 10
	}
	if len(cfg.Cgroup.JobDirPatterns) == 0 {
		cfg.Cgroup.JobDirPatterns = append([]string(nil), defaultCgroupJobDirPatterns...)
	}
	if len(cfg.Cgroup.ProcFilePatterns) == 0 {
		cfg.Cgroup.ProcFilePatterns = append([]string(nil), defaultCgroupProcFilePatterns...)
	}
	exportPerJob = cfg.IncludeJobInfo
	exportProgramUser = cfg.IncludeUserLabel
	scontrolJobFallback = cfg.ScontrolFallback

	for _, base := range cfg.Rules.IgnoreBases {
		base = baseName(base)
		if base != "" {
			ignoreBases[base] = struct{}{}
		}
	}
	for base, program := range cfg.Rules.Exact {
		base = baseName(base)
		program = strings.TrimSpace(strings.ToLower(program))
		if base != "" && program != "" {
			exactBaseMap[base] = program
		}
	}
	configuredRegexRules = configuredRegexRules[:0]
	for _, rule := range cfg.Rules.Regex {
		if strings.TrimSpace(rule.Pattern) == "" || strings.TrimSpace(rule.Program) == "" {
			continue
		}
		re, err := regexp.Compile("(?i)" + rule.Pattern)
		if err != nil {
			continue
		}
		configuredRegexRules = append(configuredRegexRules, configuredRegexRule{
			re:      re,
			program: strings.TrimSpace(strings.ToLower(rule.Program)),
		})
	}

	return &Collector{
		nodeName:               cfg.NodeName,
		schedulerEnabled:       cfg.SchedulerEnabled,
		cgroupEnabled:          cfg.Cgroup.Enabled,
		cgroupRoots:            append([]string(nil), cfg.Cgroup.Roots...),
		cgroupMaxWalkDepth:     cfg.Cgroup.MaxWalkDepth,
		cgroupProcFilePatterns: append([]string(nil), cfg.Cgroup.ProcFilePatterns...),
		cgroupJobIDPatterns:    compileCgroupJobIDPatterns(cfg.Cgroup.JobDirPatterns),
		procUIDFilter:          newProcUIDFilter(cfg),
	}
}

func (c *Collector) Name() string { return "slurm_program" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	node := strings.TrimSpace(c.nodeName)
	if node == "" {
		node = os.Getenv("NODE_NAME")
	}
	if node == "" {
		node = os.Getenv("SLURMD_NODENAME")
	}
	if node == "" {
		node = shortHostname()
	}
	node = sanitizeLabelValue(node, 120)
	cluster := getClusterName(ctx, c.schedulerEnabled)

	jobs := make(map[string]*JobInfo)
	badLines := 0
	localJobIDMap := make(map[string]string)
	var matchJobID func(string) string
	if c.schedulerEnabled {
		var err error
		jobs, badLines, err = getSqueueJobs(ctx, node)
		if err != nil {
			return nil, err
		}
		matchJobID, _, localJobIDMap = buildJobMatcher(jobs)
	} else {
		matchJobID = localJobIDMatcher
	}

	procs, extraJobIDs := c.scanProcs(ctx, matchJobID)
	if !c.schedulerEnabled {
		jobs = buildLocalJobs(procs)
	}
	cache := readProgramCacheForJobs(cluster, jobs)
	_, _, userJobs := makeExactBaseMaps(jobs)
	attachFallbackProcesses(procs, jobs, userJobs)

	detailJobs := jobsNeedingDetails(jobs, procs, cache)
	details := getScontrolJobDetails(ctx, detailJobs, c.schedulerEnabled)
	applyScontrolJobNames(jobs, details)

	results, localMatched, fallbackSqueue, otherFallback := classifyJobs(jobs, procs, details, cache)
	writeProgramCache(cluster, node, results)

	return buildMetrics(cluster, node, jobs, badLines, extraJobIDs, localJobIDMap, results, localMatched, fallbackSqueue, otherFallback), nil
}

func addMetric(out *[]metrics.Metric, name string, labels map[string]string, value float64) {
	copied := make(map[string]string, len(labels))
	for k, v := range labels {
		copied[k] = v
	}
	*out = append(*out, metrics.Metric{Name: name, Labels: copied, Value: value})
}

func buildMetrics(cluster, node string, jobs map[string]*JobInfo, badLines int, extraJobIDs stringSet, localJobIDMap map[string]string, results map[string]*JobResult, localMatched, fallbackSqueue, otherFallback int) []metrics.Metric {
	base := map[string]string{"cluster": cluster, "node": node}
	out := make([]metrics.Metric, 0, 32+len(results)*3)

	addMetric(&out, "slurm_real_program_local_collect_timestamp_seconds", base, float64(time.Now().Unix()))
	addMetric(&out, "slurm_real_program_local_up", base, 1)
	addMetric(&out, "slurm_real_program_local_scrape_success", base, 1)
	addMetric(&out, "slurm_real_program_local_squeue_jobs_total", base, float64(len(jobs)))
	addMetric(&out, "slurm_real_program_local_job_count", base, float64(len(jobs)))
	addMetric(&out, "slurm_real_program_local_jobs_with_local_process_total", base, float64(localMatched))
	addMetric(&out, "slurm_real_program_local_fallback_squeue_jobs_total", base, float64(fallbackSqueue))
	addMetric(&out, "slurm_real_program_local_other_fallback_jobs_total", base, float64(otherFallback))
	addMetric(&out, "slurm_real_program_local_extra_local_jobs_total", base, float64(len(extraJobIDs)))
	addMetric(&out, "slurm_real_program_local_local_jobid_map_total", base, float64(len(localJobIDMap)))
	addMetric(&out, "slurm_real_program_local_squeue_parse_bad_lines_total", base, float64(badLines))

	remoteCacheJobs := 0
	metadataJobs := 0
	programJobs := make(map[metricKey]int)
	programProcs := make(map[metricKey]int)
	for _, result := range results {
		switch result.Source {
		case "remote_cache":
			remoteCacheJobs++
		case "scontrol_metadata", "batch_script", "local_script":
			metadataJobs++
		}
		userLabel := result.User
		if !exportProgramUser {
			userLabel = "all"
		}
		key := metricKey{Program: result.Program, User: userLabel, State: result.State}
		programJobs[key]++
		programProcs[key] += result.Processes
	}
	addMetric(&out, "slurm_real_program_local_remote_cache_jobs_total", base, float64(remoteCacheJobs))
	addMetric(&out, "slurm_real_program_local_metadata_fallback_jobs_total", base, float64(metadataJobs))

	keys := make([]metricKey, 0, len(programJobs))
	for key := range programJobs {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Program != keys[j].Program {
			return keys[i].Program < keys[j].Program
		}
		if keys[i].User != keys[j].User {
			return keys[i].User < keys[j].User
		}
		return keys[i].State < keys[j].State
	})
	for _, key := range keys {
		labels := cloneLabels(base)
		labels["program"] = key.Program
		labels["user"] = key.User
		labels["state"] = key.State
		addMetric(&out, "slurm_real_program_local_program_jobs", labels, float64(programJobs[key]))
		addMetric(&out, "slurm_real_program_local_program_processes", labels, float64(programProcs[key]))
	}

	if exportPerJob {
		ids := make([]string, 0, len(results))
		for jid := range results {
			ids = append(ids, jid)
		}
		sort.Strings(ids)
		for _, jid := range ids {
			result := results[jid]
			labels := cloneLabels(base)
			labels["jobid"] = result.JobID
			labels["jobname"] = result.JobName
			labels["user"] = result.User
			labels["state"] = result.State
			labels["program"] = result.Program
			labels["source"] = result.Source
			addMetric(&out, "slurm_real_program_local_job_processes", labels, float64(result.Processes))
			addMetric(&out, "slurm_real_program_local_job_present", labels, 1)
			addMetric(&out, "slurm_real_program_local_job_info", labels, 1)
		}
	}

	if exportScriptInfo {
		ids := make([]string, 0, len(results))
		for jid := range results {
			ids = append(ids, jid)
		}
		sort.Strings(ids)
		for _, jid := range ids {
			result := results[jid]
			if result.Script == "" {
				continue
			}
			labels := cloneLabels(base)
			labels["jobid"] = result.JobID
			labels["user"] = result.User
			labels["state"] = result.State
			labels["program"] = result.Program
			labels["script"] = result.Script
			addMetric(&out, "slurm_real_program_local_job_script_info", labels, 1)
		}
	}

	return out
}
