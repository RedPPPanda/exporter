package config

import (
	"os"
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

type Config struct {
	Server     ServerConfig     `yaml:"server"`
	Metrics    MetricsConfig    `yaml:"metrics"`
	Collectors CollectorsConfig `yaml:"collectors"`
}

type ServerConfig struct {
	Listen      string `yaml:"listen"`
	MetricsPath string `yaml:"metrics_path"`
}

type MetricsConfig struct {
	Prefix string `yaml:"prefix"`
}

type CollectorConfig struct {
	Enabled  bool     `yaml:"enabled"`
	Interval Duration `yaml:"interval"`
	Timeout  Duration `yaml:"timeout"`
}

type CollectorsConfig struct {
	System      SystemConfig        `yaml:"system"`
	Network     NetworkConfig       `yaml:"network"`
	Filesystem  FilesystemConfig    `yaml:"filesystem"`
	Checks      ChecksConfig        `yaml:"checks"`
	NVIDIA      NVIDIAConfig        `yaml:"nvidia"`
	Accelerator CustomCommandConfig `yaml:"accelerator_custom"`
	IPMI        IPMIConfig          `yaml:"ipmi"`
	Slurm       SlurmConfig         `yaml:"slurm"`
	Users       UsersConfig         `yaml:"users"`
	GPFS        CollectorConfig     `yaml:"gpfs"`
}

type SystemConfig struct {
	CollectorConfig `yaml:",inline"`
}

type NetworkConfig struct {
	CollectorConfig   `yaml:",inline"`
	ExcludeInterfaces []string `yaml:"exclude_interfaces"`
}

type FilesystemConfig struct {
	CollectorConfig     `yaml:",inline"`
	ExcludeFSTypes      []string `yaml:"exclude_fstypes"`
	ExcludeMountpoints  []string `yaml:"exclude_mountpoints"`
	ExpectedMountpoints []string `yaml:"expected_mountpoints"`
}

type ChecksConfig struct {
	CollectorConfig `yaml:",inline"`
	Files           []FileCheckConfig `yaml:"files"`
}

type FileCheckConfig struct {
	Path   string `yaml:"path"`
	SHA256 bool   `yaml:"sha256"`
}

type NVIDIAConfig struct {
	CollectorConfig `yaml:",inline"`
	Command         string `yaml:"command"`
}

type CustomCommandConfig struct {
	CollectorConfig `yaml:",inline"`
	Command         string            `yaml:"command"`
	Parser          string            `yaml:"parser"`
	Labels          map[string]string `yaml:"labels"`
}

type IPMIConfig struct {
	CollectorConfig `yaml:",inline"`
	Command         string `yaml:"command"`
	Mode            string `yaml:"mode"`
}

type SlurmConfig struct {
	CollectorConfig  `yaml:",inline"`
	Scontrol         string `yaml:"scontrol"`
	Squeue           string `yaml:"squeue"`
	NodeName         string `yaml:"node_name"`
	CollectProcesses bool   `yaml:"collect_processes"`
}

type UsersConfig struct {
	CollectorConfig        `yaml:",inline"`
	CollectLoginSessions   bool `yaml:"collect_login_sessions"`
	CollectZombieProcesses bool `yaml:"collect_zombie_processes"`
}

func Default() Config {
	return Config{
		Server:  ServerConfig{Listen: ":9108", MetricsPath: "/metrics"},
		Metrics: MetricsConfig{Prefix: "node_ext"},
		Collectors: CollectorsConfig{
			System:      SystemConfig{CollectorConfig: enabled(10*time.Second, 3*time.Second)},
			Network:     NetworkConfig{CollectorConfig: enabled(10*time.Second, 3*time.Second), ExcludeInterfaces: []string{"^lo$", "^docker.*", "^veth.*", "^br-.*"}},
			Filesystem:  FilesystemConfig{CollectorConfig: enabled(30*time.Second, 5*time.Second), ExcludeFSTypes: []string{"tmpfs", "devtmpfs", "overlay", "squashfs", "proc", "sysfs", "cgroup", "cgroup2", "devpts", "securityfs", "debugfs", "tracefs", "bpf", "pstore", "efivarfs", "configfs", "fusectl", "mqueue", "hugetlbfs", "autofs", "binfmt_misc", "rpc_pipefs"}, ExcludeMountpoints: []string{"^/run", "^/var/lib/docker", "^/sys/fs/cgroup"}},
			Checks:      ChecksConfig{CollectorConfig: CollectorConfig{Enabled: false, Interval: Duration{60 * time.Second}, Timeout: Duration{5 * time.Second}}},
			NVIDIA:      NVIDIAConfig{CollectorConfig: enabled(10*time.Second, 5*time.Second), Command: "nvidia-smi"},
			Accelerator: CustomCommandConfig{CollectorConfig: CollectorConfig{Enabled: false, Interval: Duration{30 * time.Second}, Timeout: Duration{5 * time.Second}}, Parser: "reserved"},
			IPMI:        IPMIConfig{CollectorConfig: enabled(60*time.Second, 15*time.Second), Command: "ipmitool", Mode: "sensor"},
			Slurm:       SlurmConfig{CollectorConfig: enabled(30*time.Second, 10*time.Second), Scontrol: "scontrol", Squeue: "squeue", CollectProcesses: true},
			Users:       UsersConfig{CollectorConfig: enabled(300*time.Second, 10*time.Second), CollectLoginSessions: true, CollectZombieProcesses: false},
			GPFS:        CollectorConfig{Enabled: false, Interval: Duration{60 * time.Second}, Timeout: Duration{10 * time.Second}},
		},
	}
}

func enabled(interval, timeout time.Duration) CollectorConfig {
	return CollectorConfig{Enabled: true, Interval: Duration{interval}, Timeout: Duration{timeout}}
}

func Load(path string) (Config, error) {
	cfg := Default()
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
