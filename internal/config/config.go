package config

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gopkg.in/yaml.v3"
)

type Duration struct {
	time.Duration
}

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var raw string
	if err := value.Decode(&raw); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return err
	}
	d.Duration = parsed
	return nil
}

func (d Duration) MarshalYAML() (interface{}, error) {
	if d.Duration == 0 {
		return "0s", nil
	}
	return d.Duration.String(), nil
}

type Config struct {
	Server     ServerConfig     `yaml:"server"`
	Metrics    MetricsConfig    `yaml:"metrics"`
	Runtime    RuntimeConfig    `yaml:"runtime"`
	Collectors CollectorsConfig `yaml:"collectors"`
}

type ServerConfig struct {
	Listen      string `yaml:"listen"`
	MetricsPath string `yaml:"metrics_path"`
}

type MetricsConfig struct {
	Prefix    string                  `yaml:"prefix"`
	Groups    map[string][]string     `yaml:"groups"`
	Endpoints []MetricsEndpointConfig `yaml:"endpoints"`
}

type MetricsEndpointConfig struct {
	Path       string   `yaml:"path"`
	Groups     []string `yaml:"groups"`
	Collectors []string `yaml:"collectors"`
}

type RuntimeConfig struct {
	CollectionJitterRatio float64 `yaml:"collection_jitter_ratio"`
}

type CollectorConfig struct {
	Enabled  bool     `yaml:"enabled"`
	Interval Duration `yaml:"interval"`
	Timeout  Duration `yaml:"timeout"`
}

type CollectorsConfig struct {
	System       SystemConfig        `yaml:"system"`
	Network      NetworkConfig       `yaml:"network"`
	Diskstats    DiskstatsConfig     `yaml:"diskstats"`
	Pressure     PressureConfig      `yaml:"pressure"`
	VMStat       VMStatConfig        `yaml:"vmstat"`
	Sockstat     CollectorConfig     `yaml:"sockstat"`
	Ethtool      EthtoolConfig       `yaml:"ethtool"`
	Netstat      NetstatConfig       `yaml:"netstat"`
	Textfile     TextfileConfig      `yaml:"textfile"`
	Filesystem   FilesystemConfig    `yaml:"filesystem"`
	Checks       ChecksConfig        `yaml:"checks"`
	Services     ServicesConfig      `yaml:"services"`
	IB           IBConfig            `yaml:"ib"`
	EDAC         CollectorConfig     `yaml:"edac"`
	PCIeAER      PCIeAERConfig       `yaml:"pcie_aer"`
	NetdevStats  NetdevStatsConfig   `yaml:"netdev_stats"`
	OOM          OOMConfig           `yaml:"oom"`
	NVIDIA       NVIDIAConfig        `yaml:"nvidia"`
	Accelerator  CustomCommandConfig `yaml:"accelerator_custom"`
	IPMI         IPMIConfig          `yaml:"ipmi"`
	Slurm        SlurmConfig         `yaml:"slurm"`
	SlurmProgram SlurmProgramConfig  `yaml:"slurm_program"`
	SlurmGlobal  SlurmGlobalConfig   `yaml:"slurm_global"`
	SlurmAcct    SlurmAcctConfig     `yaml:"slurm_acct"`
	GPFSAPI      GPFSAPIConfig       `yaml:"gpfs_api"`
	IBSwitch     IBSwitchConfig      `yaml:"ib_switch_ports"`
	Users        UsersConfig         `yaml:"users"`
	GPFS         GPFSConfig          `yaml:"gpfs"`
}

type SystemConfig struct {
	CollectorConfig `yaml:",inline"`
}

type NetworkConfig struct {
	CollectorConfig   `yaml:",inline"`
	ExcludeInterfaces []string `yaml:"exclude_interfaces"`
}

type DiskstatsConfig struct {
	CollectorConfig `yaml:",inline"`
	IncludeDevices  []string `yaml:"include_devices"`
	ExcludeDevices  []string `yaml:"exclude_devices"`
}

type PressureConfig struct {
	CollectorConfig `yaml:",inline"`
	Resources       []string `yaml:"resources"`
}

type VMStatConfig struct {
	CollectorConfig `yaml:",inline"`
	Fields          []string `yaml:"fields"`
}

type EthtoolConfig struct {
	CollectorConfig   `yaml:",inline"`
	ExcludeInterfaces []string `yaml:"exclude_interfaces"`
	CollectStats      bool     `yaml:"collect_stats"`
	IncludeStats      []string `yaml:"include_stats"`
	Command           string   `yaml:"command"`
}

type NetstatConfig struct {
	CollectorConfig `yaml:",inline"`
	Fields          []string `yaml:"fields"`
}

type TextfileConfig struct {
	CollectorConfig  `yaml:",inline"`
	Directories      []string `yaml:"directories"`
	MaxFileSizeBytes int64    `yaml:"max_file_size_bytes"`
	IncludeMetrics   []string `yaml:"include_metrics"`
	ExcludeMetrics   []string `yaml:"exclude_metrics"`
}

type FilesystemConfig struct {
	CollectorConfig        `yaml:",inline"`
	ExcludeFSTypes         []string `yaml:"exclude_fstypes"`
	ExcludeMountpoints     []string `yaml:"exclude_mountpoints"`
	ExpectedMountpoints    []string `yaml:"expected_mountpoints"`
	HealthCheckMountpoints []string `yaml:"health_check_mountpoints"`
	CheckAllMountsHealth   bool     `yaml:"check_all_mounts_health"`
}

type ChecksConfig struct {
	CollectorConfig `yaml:",inline"`
	Files           []FileCheckConfig `yaml:"files"`
}

type FileCheckConfig struct {
	Path   string `yaml:"path"`
	SHA256 bool   `yaml:"sha256"`
}

type ServicesConfig struct {
	CollectorConfig `yaml:",inline"`
	Names           []string `yaml:"names"`
}

type IBConfig struct {
	CollectorConfig      `yaml:",inline"`
	Prefer               string   `yaml:"prefer"`
	SysfsBasePath        string   `yaml:"sysfs_base_path"`
	CounterPathTemplates []string `yaml:"counter_path_templates"`
}

type PCIeAERConfig struct {
	CollectorConfig `yaml:",inline"`
	Roots           []string `yaml:"roots"`
	MaxWalkDepth    int      `yaml:"max_walk_depth"`
}

type NetdevStatsConfig struct {
	CollectorConfig   `yaml:",inline"`
	ExcludeInterfaces []string `yaml:"exclude_interfaces"`
	IncludeStats      []string `yaml:"include_stats"`
}

type OOMConfig struct {
	CollectorConfig `yaml:",inline"`
	Sources         []string `yaml:"sources"`
	JournalCommand  string   `yaml:"journal_command"`
	DmesgCommand    string   `yaml:"dmesg_command"`
	Since           string   `yaml:"since"`
	IncludeMessages bool     `yaml:"include_messages"`
	MaxMessages     int      `yaml:"max_messages"`
}

type NVIDIAConfig struct {
	CollectorConfig  `yaml:",inline"`
	Command          string   `yaml:"command"`
	Profile          string   `yaml:"profile"`
	CollectProcesses bool     `yaml:"collect_processes"`
	IncludeUserLabel bool     `yaml:"include_user_label"`
	UIDLookupCommand string   `yaml:"uid_lookup_command"`
	UIDCacheTTL      Duration `yaml:"uid_cache_ttl"`
}

type CustomCommandConfig struct {
	CollectorConfig `yaml:",inline"`
	Command         string            `yaml:"command"`
	Parser          string            `yaml:"parser"`
	Labels          map[string]string `yaml:"labels"`
}

type IPMIConfig struct {
	CollectorConfig `yaml:",inline"`
	Command         string   `yaml:"command"`
	Mode            string   `yaml:"mode"`
	IncludeSensors  []string `yaml:"include_sensors"`
	ExcludeSensors  []string `yaml:"exclude_sensors"`
}

type SlurmConfig struct {
	CollectorConfig          `yaml:",inline"`
	Scontrol                 string                      `yaml:"scontrol"`
	Squeue                   string                      `yaml:"squeue"`
	NodeName                 string                      `yaml:"node_name"`
	SchedulerEnabled         bool                        `yaml:"scheduler_enabled"`
	SchedulerRefreshInterval Duration                    `yaml:"scheduler_refresh_interval"`
	CollectProcesses         bool                        `yaml:"collect_processes"`
	IncludeUserLabel         bool                        `yaml:"include_user_label"`
	ProcessDiscovery         SlurmProcessDiscoveryConfig `yaml:"process_discovery"`
	Cgroup                   SlurmCgroupConfig           `yaml:"cgroup"`
	UserResolve              SlurmUserResolveConfig      `yaml:"user_resolve"`
}

type SlurmProcessDiscoveryConfig struct {
	Methods []string `yaml:"methods"`
}

type SlurmCgroupConfig struct {
	Enabled            bool     `yaml:"enabled"`
	Roots              []string `yaml:"roots"`
	MaxWalkDepth       int      `yaml:"max_walk_depth"`
	JobDirPatterns     []string `yaml:"job_dir_patterns"`
	ProcFilePatterns   []string `yaml:"proc_file_patterns"`
	MemoryCurrentFiles []string `yaml:"memory_current_files"`
}

type SlurmUserResolveConfig struct {
	Enabled             bool     `yaml:"enabled"`
	RefreshInterval     Duration `yaml:"refresh_interval"`
	JobUserCacheTTL     Duration `yaml:"job_user_cache_ttl"`
	UIDCacheTTL         Duration `yaml:"uid_cache_ttl"`
	UIDNegativeCacheTTL Duration `yaml:"uid_negative_cache_ttl"`
	UIDLookupCommand    string   `yaml:"uid_lookup_command"`
}

type SlurmProgramConfig struct {
	CollectorConfig    `yaml:",inline"`
	IncludeUserLabel   bool                    `yaml:"include_user_label"`
	IncludeJobInfo     bool                    `yaml:"include_job_info"`
	IncludeProcessInfo bool                    `yaml:"include_process_info"`
	MaxProcessesPerJob int                     `yaml:"max_processes_per_job"`
	Squeue             string                  `yaml:"squeue"`
	Scontrol           string                  `yaml:"scontrol"`
	NodeName           string                  `yaml:"node_name"`
	States             []string                `yaml:"states"`
	SchedulerEnabled   bool                    `yaml:"scheduler_enabled"`
	ScontrolFallback   bool                    `yaml:"scontrol_fallback"`
	ScontrolCacheTTL   Duration                `yaml:"scontrol_cache_ttl"`
	ScontrolRetryTTL   Duration                `yaml:"scontrol_retry_ttl"`
	FallbackUIDMin     int                     `yaml:"fallback_uid_min"`
	FallbackUIDMax     int                     `yaml:"fallback_uid_max"`
	ExcludeUsers       []string                `yaml:"exclude_users"`
	ExcludeUIDs        []int                   `yaml:"exclude_uids"`
	Cgroup             SlurmCgroupConfig       `yaml:"cgroup"`
	Rules              SlurmProgramRulesConfig `yaml:"rules"`
}

type SlurmProgramRulesConfig struct {
	IgnoreBases []string                `yaml:"ignore_bases"`
	Exact       map[string]string       `yaml:"exact"`
	Regex       []SlurmProgramRegexRule `yaml:"regex"`
}

type SlurmProgramRegexRule struct {
	Pattern string `yaml:"pattern"`
	Program string `yaml:"program"`
}

type SlurmGlobalConfig struct {
	CollectorConfig         `yaml:",inline"`
	Scontrol                string   `yaml:"scontrol"`
	Squeue                  string   `yaml:"squeue"`
	IncludeJobs             bool     `yaml:"include_jobs"`
	IncludeNodes            bool     `yaml:"include_nodes"`
	IncludeJobNodes         bool     `yaml:"include_job_nodes"`
	JobNodeCacheTTL         Duration `yaml:"job_node_cache_ttl"`
	JobNodeFailedRetryTTL   Duration `yaml:"job_node_failed_retry_ttl"`
	JobNodeRetainTTL        Duration `yaml:"job_node_retain_ttl"`
	IncludeJobDetailPaths   bool     `yaml:"include_job_detail_paths"`
	JobDetailCacheTTL       Duration `yaml:"job_detail_cache_ttl"`
	JobDetailFailedRetryTTL Duration `yaml:"job_detail_failed_retry_ttl"`
	JobDetailCachePath      string   `yaml:"job_detail_cache_path"`
	JobDetailPathLabels     []string `yaml:"job_detail_path_labels"`
	States                  []string `yaml:"states"`
}

type SlurmAcctConfig struct {
	CollectorConfig   `yaml:",inline"`
	Sacct             string   `yaml:"sacct"`
	Since             string   `yaml:"since"`
	IncludeStates     []string `yaml:"include_states"`
	TerminalCacheTTL  Duration `yaml:"terminal_cache_ttl"`
	TerminalCachePath string   `yaml:"terminal_cache_path"`
}

type IBSwitchConfig struct {
	CollectorConfig `yaml:",inline"`
	Command         string           `yaml:"command"`
	LocalHCA        string           `yaml:"local_hca"`
	LocalPort       string           `yaml:"local_port"`
	MappingFile     string           `yaml:"mapping_file"`
	MaxConcurrency  int              `yaml:"max_concurrency"`
	ValidHeadroom   float64          `yaml:"valid_headroom_ratio"`
	Switches        []IBSwitchTarget `yaml:"switches"`
}

type IBSwitchTarget struct {
	LID   string `yaml:"lid"`
	Ports string `yaml:"ports"`
}

type GPFSAPIConfig struct {
	CollectorConfig `yaml:",inline"`
	Instances       []GPFSAPIInstanceConfig    `yaml:"instances"`
	MetricNames     GPFSAPIMetricNames         `yaml:"metric_names"`
	LatencyScale    float64                    `yaml:"latency_scale"`
	Management      GPFSAPIManagementConfig    `yaml:"management"`
	Quota           GPFSAPIQuotaConfig         `yaml:"quota"`
	RecoveryGroups  GPFSAPIRecoveryConfig      `yaml:"recovery_groups"`
	PhysicalDisks   GPFSAPIPhysicalDiskConfig  `yaml:"physical_disks"`
	IdentityCache   GPFSAPIIdentityCacheConfig `yaml:"identity_cache"`
}

type GPFSAPIInstanceConfig struct {
	Name               string            `yaml:"name"`
	BaseURL            string            `yaml:"base_url"`
	Username           string            `yaml:"username"`
	Password           string            `yaml:"password"`
	UsernameEnv        string            `yaml:"username_env"`
	PasswordEnv        string            `yaml:"password_env"`
	BucketSize         int               `yaml:"bucket_size"`
	InsecureSkipVerify bool              `yaml:"insecure_skip_verify"`
	NodeKeySeparator   string            `yaml:"node_key_separator"`
	NodeKeyIndex       int               `yaml:"node_key_index"`
	Headers            map[string]string `yaml:"headers"`
	QueryGroups        [][]string        `yaml:"query_groups"`
}

type GPFSAPIMetricNames struct {
	ReadOps        string `yaml:"read_ops"`
	WriteOps       string `yaml:"write_ops"`
	BytesRead      string `yaml:"bytes_read"`
	BytesWritten   string `yaml:"bytes_written"`
	QueueWaitRead  string `yaml:"queue_wait_read"`
	QueueWaitWrite string `yaml:"queue_wait_write"`
}

type GPFSAPIManagementConfig struct {
	Enabled         bool     `yaml:"enabled"`
	RefreshInterval Duration `yaml:"refresh_interval"`
	Timeout         Duration `yaml:"timeout"`
	Filesystems     []string `yaml:"filesystems"`
	CollectFilesets bool     `yaml:"collect_filesets"`
}

type GPFSAPIQuotaConfig struct {
	Enabled         bool     `yaml:"enabled"`
	RefreshInterval Duration `yaml:"refresh_interval"`
	Timeout         Duration `yaml:"timeout"`
	Filesystems     []string `yaml:"filesystems"`
	Filesets        []string `yaml:"filesets"`
	IncludeTypes    []string `yaml:"include_types"`
	BlockUnitBytes  float64  `yaml:"block_unit_bytes"`
	MaxPages        int      `yaml:"max_pages"`
	MaxEntries      int      `yaml:"max_entries"`
	EmitZeroLimits  bool     `yaml:"emit_zero_limits"`
	EmitZeroUsage   bool     `yaml:"emit_zero_usage"`
}

type GPFSAPIRecoveryConfig struct {
	Enabled         bool     `yaml:"enabled"`
	RefreshInterval Duration `yaml:"refresh_interval"`
	Timeout         Duration `yaml:"timeout"`
	MaxGroups       int      `yaml:"max_groups"`
}

type GPFSAPIPhysicalDiskConfig struct {
	Enabled         bool     `yaml:"enabled"`
	RefreshInterval Duration `yaml:"refresh_interval"`
	Timeout         Duration `yaml:"timeout"`
	MaxGroups       int      `yaml:"max_groups"`
	MaxDisks        int      `yaml:"max_disks"`
}

type GPFSAPIIdentityCacheConfig struct {
	Enabled              bool     `yaml:"enabled"`
	Command              string   `yaml:"command"`
	PositiveTTL          Duration `yaml:"positive_ttl"`
	NegativeTTL          Duration `yaml:"negative_ttl"`
	PersistPath          string   `yaml:"persist_path"`
	MaxLookupsPerCollect int      `yaml:"max_lookups_per_collect"`
}

type GPFSConfig struct {
	CollectorConfig        `yaml:",inline"`
	Command                string   `yaml:"command"`
	Filesystems            []string `yaml:"filesystems"`
	CollectFSIO            bool     `yaml:"collect_fs_io"`
	CollectLocIO           bool     `yaml:"collect_loc_io"`
	IncludeMMPMonNodeLabel bool     `yaml:"include_mmpmon_node_label"`
}

type UsersConfig struct {
	CollectorConfig        `yaml:",inline"`
	CollectLoginSessions   bool `yaml:"collect_login_sessions"`
	CollectLoginHistory    bool `yaml:"collect_login_history"`
	LoginHistoryLimit      int  `yaml:"login_history_limit"`
	CollectZombieProcesses bool `yaml:"collect_zombie_processes"`
}

func Default() Config {
	return Config{
		Server:  ServerConfig{Listen: ":9108", MetricsPath: "/metrics"},
		Metrics: MetricsConfig{Prefix: "node_ext", Groups: defaultNodeMetricGroups(), Endpoints: defaultNodeEndpoints()},
		Runtime: RuntimeConfig{CollectionJitterRatio: 0.1},
		Collectors: CollectorsConfig{
			System:     SystemConfig{CollectorConfig: enabled(10*time.Second, 3*time.Second)},
			Network:    NetworkConfig{CollectorConfig: enabled(10*time.Second, 3*time.Second), ExcludeInterfaces: []string{"^lo$", "^docker.*", "^veth.*", "^br-.*"}},
			Diskstats:  DiskstatsConfig{CollectorConfig: enabled(30*time.Second, 3*time.Second), ExcludeDevices: []string{"^loop.*", "^ram.*", "^dm-.*"}},
			Pressure:   PressureConfig{CollectorConfig: enabled(30*time.Second, 3*time.Second), Resources: []string{"cpu", "memory", "io"}},
			VMStat:     VMStatConfig{CollectorConfig: enabled(30*time.Second, 3*time.Second), Fields: []string{"pgmajfault", "pswpin", "pswpout", "oom_kill", "allocstall_normal", "pgscan_kswapd", "pgsteal_kswapd"}},
			Sockstat:   enabled(30*time.Second, 3*time.Second),
			Ethtool:    EthtoolConfig{CollectorConfig: enabled(60*time.Second, 5*time.Second), ExcludeInterfaces: []string{"^lo$", "^docker.*", "^veth.*", "^br-.*"}, Command: "ethtool"},
			Netstat:    NetstatConfig{CollectorConfig: enabled(30*time.Second, 3*time.Second), Fields: []string{"Tcp_RetransSegs", "Tcp_InSegs", "Tcp_OutSegs", "Tcp_CurrEstab", "Ip_InDiscards", "Ip_OutDiscards"}},
			Textfile:   TextfileConfig{CollectorConfig: CollectorConfig{Enabled: false, Interval: Duration{60 * time.Second}, Timeout: Duration{5 * time.Second}}, Directories: []string{"/var/lib/node_exporter/textfile_collector"}, MaxFileSizeBytes: 1048576},
			Filesystem: FilesystemConfig{CollectorConfig: enabled(30*time.Second, 5*time.Second), ExcludeFSTypes: []string{"tmpfs", "devtmpfs", "overlay", "squashfs", "proc", "sysfs", "cgroup", "cgroup2", "devpts", "securityfs", "debugfs", "tracefs", "bpf", "pstore", "efivarfs", "configfs", "fusectl", "mqueue", "hugetlbfs", "autofs", "binfmt_misc", "rpc_pipefs"}, ExcludeMountpoints: []string{"^/run", "^/var/lib/docker", "^/sys/fs/cgroup"}, CheckAllMountsHealth: false},
			Checks:     ChecksConfig{CollectorConfig: CollectorConfig{Enabled: false, Interval: Duration{60 * time.Second}, Timeout: Duration{5 * time.Second}}},
			Services:   ServicesConfig{CollectorConfig: enabled(60*time.Second, 5*time.Second), Names: []string{"gpfs.service", "slurmd.service", "munge.service"}},
			IB: IBConfig{
				CollectorConfig:      enabled(30*time.Second, 5*time.Second),
				Prefer:               "auto",
				SysfsBasePath:        "/sys/class/infiniband",
				CounterPathTemplates: []string{"{base}/{hca}/ports/{port}/counters"},
			},
			EDAC:        CollectorConfig{Enabled: true, Interval: Duration{300 * time.Second}, Timeout: Duration{5 * time.Second}},
			PCIeAER:     PCIeAERConfig{CollectorConfig: CollectorConfig{Enabled: true, Interval: Duration{300 * time.Second}, Timeout: Duration{10 * time.Second}}, Roots: []string{"/sys/devices"}, MaxWalkDepth: 12},
			NetdevStats: NetdevStatsConfig{CollectorConfig: CollectorConfig{Enabled: false, Interval: Duration{60 * time.Second}, Timeout: Duration{5 * time.Second}}, ExcludeInterfaces: []string{"^lo$", "^docker.*", "^veth.*", "^cni.*", "^flannel.*", "^br-.*", "^virbr.*", "^tap.*", "^tun.*", "^wg.*"}, IncludeStats: []string{"rx_errors", "tx_errors", "rx_dropped", "tx_dropped", "rx_crc_errors", "rx_frame_errors", "tx_carrier_errors", "collisions"}},
			OOM:         OOMConfig{CollectorConfig: CollectorConfig{Enabled: false, Interval: Duration{300 * time.Second}, Timeout: Duration{10 * time.Second}}, Sources: []string{"journal", "dmesg"}, JournalCommand: "journalctl", DmesgCommand: "dmesg", Since: "10m", MaxMessages: 20},
			NVIDIA:      NVIDIAConfig{CollectorConfig: enabled(30*time.Second, 10*time.Second), Command: "nvidia-smi", Profile: "extended", CollectProcesses: true, IncludeUserLabel: true, UIDLookupCommand: "getent", UIDCacheTTL: Duration{365 * 24 * time.Hour}},
			Accelerator: CustomCommandConfig{CollectorConfig: CollectorConfig{Enabled: false, Interval: Duration{30 * time.Second}, Timeout: Duration{5 * time.Second}}, Parser: "reserved"},
			IPMI:        IPMIConfig{CollectorConfig: enabled(600*time.Second, 30*time.Second), Command: "ipmitool", Mode: "sensor list", IncludeSensors: []string{".*Temp.*", ".*Fan.*", ".*Power.*", ".*Volt.*"}},
			Slurm: SlurmConfig{
				CollectorConfig:          enabled(30*time.Second, 10*time.Second),
				Scontrol:                 "scontrol",
				Squeue:                   "squeue",
				SchedulerEnabled:         false,
				SchedulerRefreshInterval: Duration{5 * time.Minute},
				CollectProcesses:         true,
				IncludeUserLabel:         true,
				ProcessDiscovery:         SlurmProcessDiscoveryConfig{Methods: []string{"cgroup", "environ"}},
				Cgroup: SlurmCgroupConfig{
					Enabled: true,
					Roots: []string{
						"/sys/fs/cgroup/system.slice/slurmstepd.scope",
						"/sys/fs/cgroup/slurm",
						"/sys/fs/cgroup",
					},
					MaxWalkDepth: 10,
					JobDirPatterns: []string{
						`job_([0-9]+)`,
						`job([0-9]+)`,
						`slurmstepd.*job_([0-9]+)`,
					},
					ProcFilePatterns: []string{
						"step_*/user/task_*/cgroup.procs",
						"step_*/cgroup.procs",
						"cgroup.procs",
						"tasks",
					},
					MemoryCurrentFiles: []string{"memory.current", "memory.usage_in_bytes"},
				},
				UserResolve: SlurmUserResolveConfig{
					Enabled:             true,
					RefreshInterval:     Duration{5 * time.Minute},
					JobUserCacheTTL:     Duration{time.Hour},
					UIDCacheTTL:         Duration{365 * 24 * time.Hour},
					UIDNegativeCacheTTL: Duration{5 * time.Minute},
					UIDLookupCommand:    "getent",
				},
			},
			SlurmProgram: SlurmProgramConfig{
				CollectorConfig:    CollectorConfig{Enabled: true, Interval: Duration{60 * time.Second}, Timeout: Duration{10 * time.Second}},
				IncludeUserLabel:   true,
				IncludeJobInfo:     true,
				IncludeProcessInfo: false,
				MaxProcessesPerJob: 20,
				Squeue:             "squeue",
				Scontrol:           "scontrol",
				States:             []string{"RUNNING", "COMPLETING"},
				SchedulerEnabled:   false,
				ScontrolFallback:   true,
				ScontrolCacheTTL:   Duration{24 * time.Hour},
				ScontrolRetryTTL:   Duration{time.Minute},
				Cgroup: SlurmCgroupConfig{
					Enabled:          true,
					Roots:            []string{"/sys/fs/cgroup/system.slice/slurmstepd.scope", "/sys/fs/cgroup/slurm", "/sys/fs/cgroup"},
					MaxWalkDepth:     10,
					JobDirPatterns:   []string{`job_([0-9]+)`, `job([0-9]+)`, `slurmstepd.*job_([0-9]+)`},
					ProcFilePatterns: []string{"step_*/user/task_*/cgroup.procs", "step_*/cgroup.procs", "cgroup.procs", "tasks"},
				},
				Rules: defaultSlurmProgramRules(),
			},
			SlurmGlobal: SlurmGlobalConfig{
				CollectorConfig:         CollectorConfig{Enabled: false, Interval: Duration{60 * time.Second}, Timeout: Duration{15 * time.Second}},
				Scontrol:                "scontrol",
				Squeue:                  "squeue",
				IncludeJobs:             true,
				IncludeNodes:            true,
				IncludeJobNodes:         true,
				JobNodeCacheTTL:         Duration{24 * time.Hour},
				JobNodeFailedRetryTTL:   Duration{time.Minute},
				JobNodeRetainTTL:        Duration{10 * time.Minute},
				IncludeJobDetailPaths:   false,
				JobDetailCacheTTL:       Duration{30 * 24 * time.Hour},
				JobDetailFailedRetryTTL: Duration{5 * time.Minute},
				JobDetailCachePath:      "/var/lib/cluster-metrics-exporter/slurm_job_detail_cache.json",
				JobDetailPathLabels:     []string{"command", "workdir", "stdout", "stderr"},
				States:                  []string{"RUNNING", "PENDING", "COMPLETING", "CONFIGURING"},
			},
			SlurmAcct: SlurmAcctConfig{
				CollectorConfig:   CollectorConfig{Enabled: false, Interval: Duration{300 * time.Second}, Timeout: Duration{30 * time.Second}},
				Sacct:             "sacct",
				Since:             "24h",
				IncludeStates:     []string{"BOOT_FAIL", "CANCELLED", "COMPLETED", "DEADLINE", "FAILED", "NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "TIMEOUT", "LAUNCH_FAILED", "RECONFIG_FAIL", "REVOKED", "SPECIAL_EXIT", "OOM"},
				TerminalCacheTTL:  Duration{30 * 24 * time.Hour},
				TerminalCachePath: "/var/lib/cluster-metrics-exporter/slurm_terminal_job_cache.json",
			},
			IBSwitch: IBSwitchConfig{
				CollectorConfig: CollectorConfig{Enabled: false, Interval: Duration{60 * time.Second}, Timeout: Duration{2 * time.Second}},
				Command:         "perfquery",
				LocalHCA:        "mlx5_0",
				LocalPort:       "1",
				MappingFile:     "/usr/local/etc/node-metrics-exporter/ib-switch-mapping.csv",
				MaxConcurrency:  3,
				ValidHeadroom:   1.05,
			},
			GPFSAPI: GPFSAPIConfig{
				CollectorConfig: CollectorConfig{Enabled: false, Interval: Duration{30 * time.Second}, Timeout: Duration{20 * time.Second}},
				Instances: []GPFSAPIInstanceConfig{
					{
						Name:               "default",
						BaseURL:            "https://127.0.0.1:443/scalemgmt/v2/perfmon/data",
						UsernameEnv:        "GPFS_API_USER",
						PasswordEnv:        "GPFS_API_PASSWORD",
						BucketSize:         30,
						InsecureSkipVerify: true,
						NodeKeySeparator:   "|",
						NodeKeyIndex:       0,
					},
				},
				MetricNames: GPFSAPIMetricNames{
					ReadOps:        "gpfs_nsdds_read_ops",
					WriteOps:       "gpfs_nsdds_write_ops",
					BytesRead:      "gpfs_nsdds_bytes_read",
					BytesWritten:   "gpfs_nsdds_bytes_written",
					QueueWaitRead:  "gpfs_nsdds_tot_queue_wait_rd",
					QueueWaitWrite: "gpfs_nsdds_tot_queue_wait_wr",
				},
				LatencyScale: 1,
				Management: GPFSAPIManagementConfig{
					Enabled:         true,
					RefreshInterval: Duration{5 * time.Minute},
					Timeout:         Duration{20 * time.Second},
					CollectFilesets: true,
				},
				Quota: GPFSAPIQuotaConfig{
					Enabled:         false,
					RefreshInterval: Duration{24 * time.Hour},
					Timeout:         Duration{2 * time.Minute},
					Filesets:        []string{"home"},
					IncludeTypes:    []string{"USR", "GRP", "FILESET"},
					BlockUnitBytes:  1024,
					MaxPages:        200,
					MaxEntries:      100000,
					EmitZeroLimits:  true,
					EmitZeroUsage:   true,
				},
				RecoveryGroups: GPFSAPIRecoveryConfig{
					Enabled:         true,
					RefreshInterval: Duration{5 * time.Minute},
					Timeout:         Duration{30 * time.Second},
					MaxGroups:       100,
				},
				PhysicalDisks: GPFSAPIPhysicalDiskConfig{
					Enabled:         false,
					RefreshInterval: Duration{10 * time.Minute},
					Timeout:         Duration{2 * time.Minute},
					MaxGroups:       100,
					MaxDisks:        2000,
				},
				IdentityCache: GPFSAPIIdentityCacheConfig{
					Enabled:              false,
					Command:              "getent",
					PositiveTTL:          Duration{365 * 24 * time.Hour},
					NegativeTTL:          Duration{time.Hour},
					PersistPath:          "/var/lib/cluster-metrics-exporter/gpfs_identity_cache.json",
					MaxLookupsPerCollect: 500,
				},
			},
			Users: UsersConfig{CollectorConfig: enabled(300*time.Second, 10*time.Second), CollectLoginSessions: false, CollectLoginHistory: false, LoginHistoryLimit: 100, CollectZombieProcesses: false},
			GPFS: GPFSConfig{
				CollectorConfig:        CollectorConfig{Enabled: false, Interval: Duration{60 * time.Second}, Timeout: Duration{10 * time.Second}},
				Command:                "/usr/lpp/mmfs/bin/mmpmon",
				Filesystems:            []string{},
				CollectFSIO:            true,
				CollectLocIO:           true,
				IncludeMMPMonNodeLabel: false,
			},
		},
	}
}

func ClusterDefault() Config {
	cfg := Default()
	cfg.Server.Listen = ":9109"
	cfg.Metrics.Prefix = "cluster_ext"
	cfg.Metrics.Groups = defaultClusterMetricGroups()
	cfg.Metrics.Endpoints = defaultClusterEndpoints()
	cfg.Collectors.System.CollectorConfig.Enabled = false
	cfg.Collectors.Network.CollectorConfig.Enabled = false
	cfg.Collectors.Diskstats.CollectorConfig.Enabled = false
	cfg.Collectors.Pressure.CollectorConfig.Enabled = false
	cfg.Collectors.VMStat.CollectorConfig.Enabled = false
	cfg.Collectors.Sockstat.Enabled = false
	cfg.Collectors.Ethtool.CollectorConfig.Enabled = false
	cfg.Collectors.Netstat.CollectorConfig.Enabled = false
	cfg.Collectors.Textfile.CollectorConfig.Enabled = false
	cfg.Collectors.Filesystem.CollectorConfig.Enabled = false
	cfg.Collectors.Checks.CollectorConfig.Enabled = false
	cfg.Collectors.Services.CollectorConfig.Enabled = false
	cfg.Collectors.IB.CollectorConfig.Enabled = false
	cfg.Collectors.EDAC.Enabled = false
	cfg.Collectors.PCIeAER.CollectorConfig.Enabled = false
	cfg.Collectors.NetdevStats.CollectorConfig.Enabled = false
	cfg.Collectors.OOM.CollectorConfig.Enabled = false
	cfg.Collectors.NVIDIA.CollectorConfig.Enabled = false
	cfg.Collectors.Accelerator.CollectorConfig.Enabled = false
	cfg.Collectors.IPMI.CollectorConfig.Enabled = false
	cfg.Collectors.Slurm.CollectorConfig.Enabled = false
	cfg.Collectors.SlurmProgram.CollectorConfig.Enabled = false
	cfg.Collectors.Users.CollectorConfig.Enabled = false
	cfg.Collectors.GPFS.CollectorConfig.Enabled = false
	cfg.Collectors.SlurmGlobal.CollectorConfig.Enabled = true
	cfg.Collectors.SlurmAcct.CollectorConfig.Enabled = true
	cfg.Collectors.IBSwitch.CollectorConfig.Enabled = false
	cfg.Collectors.GPFSAPI.CollectorConfig.Enabled = false
	return cfg
}

func defaultNodeEndpoints() []MetricsEndpointConfig {
	return []MetricsEndpointConfig{
		{Path: "/metrics/fast", Groups: []string{"fast"}},
		{Path: "/metrics/slow", Groups: []string{"slow"}},
		{Path: "/metrics/jobs", Groups: []string{"jobs"}},
	}
}

func defaultClusterEndpoints() []MetricsEndpointConfig {
	return []MetricsEndpointConfig{
		{Path: "/metrics/cluster", Groups: []string{"cluster"}},
		{Path: "/metrics/slow", Groups: []string{"slow"}},
	}
}

func defaultNodeMetricGroups() map[string][]string {
	return map[string][]string{
		"fast": {"system", "network", "diskstats", "pressure", "vmstat", "sockstat", "ethtool", "netstat", "filesystem", "ib", "nvidia"},
		"slow": {"textfile", "checks", "services", "edac", "pcie_aer", "netdev_stats", "oom", "ipmi", "users", "gpfs"},
		"jobs": {"slurm", "slurm_program"},
	}
}

func defaultClusterMetricGroups() map[string][]string {
	return map[string][]string{
		"cluster": {"slurm_global", "slurm_acct", "ib_switch_ports", "gpfs_api", "gpfs_api_management", "gpfs_api_recovery_groups", "gpfs_api_physical_disks", "gpfs_api_quota"},
		"slow":    {"services", "textfile", "checks"},
	}
}

func enabled(interval, timeout time.Duration) CollectorConfig {
	return CollectorConfig{Enabled: true, Interval: Duration{interval}, Timeout: Duration{timeout}}
}

func defaultSlurmProgramRules() SlurmProgramRulesConfig {
	return SlurmProgramRulesConfig{
		IgnoreBases: []string{"sh", "bash", "dash", "zsh", "env", "nohup", "timeout", "time", "sleep", "slurm_script", "slurmstepd", "slurmd", "srun", "salloc", "sbatch", "mpirun", "mpiexec", "mpiexec.hydra", "orted", "prterun", "singularity", "apptainer", "docker", "podman", "ssh", "sshd"},
		Exact: map[string]string{
			"vasp_std": "vasp", "vasp_gam": "vasp", "vasp_ncl": "vasp", "vasp": "vasp",
			"g16": "gaussian", "g09": "gaussian", "g03": "gaussian", "gaussian": "gaussian",
			"pw.x": "qe", "ph.x": "qe", "cp.x": "qe", "pp.x": "qe", "dos.x": "qe", "bands.x": "qe", "projwfc.x": "qe",
			"wannier90.x": "wannier90", "wannier90": "wannier90", "postw90.x": "wannier90", "postw90": "wannier90",
			"gmx": "gromacs", "gmx_mpi": "gromacs", "mdrun": "gromacs", "mdrun_mpi": "gromacs",
			"lmp": "lammps", "lammps": "lammps", "cp2k.psmp": "cp2k", "cp2k.popt": "cp2k",
			"namd": "namd", "namd2": "namd", "namd3": "namd", "pmemd": "amber", "pmemd.cuda": "amber", "sander": "amber",
			"wrf.exe": "wrf", "real.exe": "wrf", "fluent": "ansys", "comsol": "comsol", "comsolbatch": "comsol", "abaqus": "abaqus",
			"blastn": "blast", "blastp": "blast", "bwa": "bwa", "samtools": "samtools", "bcftools": "bcftools", "hisat2": "hisat2", "star": "star", "minimap2": "minimap2",
			"python": "python", "python2": "python", "python3": "python", "pypy": "python", "R": "r", "Rscript": "r", "julia": "julia", "matlab": "matlab", "java": "java",
		},
		Regex: []SlurmProgramRegexRule{
			{Pattern: `^vasp($|[._-].*)`, Program: "vasp"},
			{Pattern: `^cp2k(\..*)?$`, Program: "cp2k"},
			{Pattern: `^(lmp|lammps).*`, Program: "lammps"},
			{Pattern: `^(gmx|gmx_mpi|mdrun|mdrun_mpi)$`, Program: "gromacs"},
			{Pattern: `^(python|python[0-9.]*|pypy[0-9]*)$`, Program: "python"},
			{Pattern: `^(R|Rscript)$`, Program: "r"},
			{Pattern: `^(wannier90|postw90)(\..*)?$`, Program: "wannier90"},
		},
	}
}

func Load(path string) (Config, error) {
	return LoadWithDefault(path, Default())
}

func LoadWithDefault(path string, defaults Config) (Config, error) {
	cfg := defaults
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil
		}
		return cfg, err
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return cfg, err
	}
	if cfg.Server.Listen == "" {
		cfg.Server.Listen = ":9108"
	}
	if cfg.Server.MetricsPath == "" {
		cfg.Server.MetricsPath = "/metrics"
	}
	if cfg.Metrics.Prefix == "" {
		cfg.Metrics.Prefix = "node_ext"
	}
	return cfg, nil
}

func Save(path string, cfg Config) error {
	if err := Validate(cfg); err != nil {
		return err
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func SaveWithBackup(path string, cfg Config) (string, error) {
	var backup string
	if _, err := os.Stat(path); err == nil {
		backup = fmt.Sprintf("%s.bak.%s", path, time.Now().Format("20060102-150405"))
		data, err := os.ReadFile(path)
		if err != nil {
			return "", err
		}
		if err := os.WriteFile(backup, data, 0644); err != nil {
			return "", err
		}
	}
	if err := Save(path, cfg); err != nil {
		return backup, err
	}
	return backup, nil
}

func WriteDefault(path string, overwrite bool) error {
	return WriteConfig(path, Default(), overwrite)
}

func WriteConfig(path string, cfg Config, overwrite bool) error {
	if !overwrite {
		if _, err := os.Stat(path); err == nil {
			return fmt.Errorf("config already exists: %s", path)
		}
	}
	return Save(path, cfg)
}

func ToYAML(cfg Config) ([]byte, error) {
	return yaml.Marshal(cfg)
}

func Validate(cfg Config) error {
	if cfg.Server.Listen == "" {
		return fmt.Errorf("server.listen is required")
	}
	if cfg.Server.MetricsPath == "" {
		return fmt.Errorf("server.metrics_path is required")
	}
	if cfg.Metrics.Prefix == "" {
		return fmt.Errorf("metrics.prefix is required")
	}
	for _, endpoint := range cfg.Metrics.Endpoints {
		if endpoint.Path == "" {
			return fmt.Errorf("metrics.endpoints.path is required")
		}
		if endpoint.Path[0] != '/' {
			return fmt.Errorf("metrics.endpoints.path must start with /: %s", endpoint.Path)
		}
	}
	return nil
}
