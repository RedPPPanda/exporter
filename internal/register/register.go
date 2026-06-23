package register

import (
	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/collector/checks"
	"node-metrics-exporter/internal/collector/diskstats"
	"node-metrics-exporter/internal/collector/edac"
	"node-metrics-exporter/internal/collector/ethtool"
	"node-metrics-exporter/internal/collector/filesystem"
	"node-metrics-exporter/internal/collector/gpfs"
	"node-metrics-exporter/internal/collector/gpfsapi"
	"node-metrics-exporter/internal/collector/gpu"
	"node-metrics-exporter/internal/collector/ib"
	"node-metrics-exporter/internal/collector/ibswitch"
	"node-metrics-exporter/internal/collector/ipmi"
	"node-metrics-exporter/internal/collector/netdevstats"
	"node-metrics-exporter/internal/collector/netstat"
	"node-metrics-exporter/internal/collector/oom"
	"node-metrics-exporter/internal/collector/pcieaer"
	"node-metrics-exporter/internal/collector/pressure"
	"node-metrics-exporter/internal/collector/services"
	"node-metrics-exporter/internal/collector/slurm"
	"node-metrics-exporter/internal/collector/slurmacct"
	"node-metrics-exporter/internal/collector/slurmglobal"
	"node-metrics-exporter/internal/collector/slurmprogram"
	"node-metrics-exporter/internal/collector/sockstat"
	"node-metrics-exporter/internal/collector/system"
	"node-metrics-exporter/internal/collector/textfile"
	"node-metrics-exporter/internal/collector/users"
	"node-metrics-exporter/internal/collector/vmstat"
	"node-metrics-exporter/internal/config"
)

func Node(r *collector.Runner, cfg config.Config) {
	add := func(c collector.Collector, cc config.CollectorConfig, group string) {
		if cc.Enabled {
			r.AddWithGroup(c, cc.Interval.Duration, cc.Timeout.Duration, group)
		}
	}

	add(system.New(cfg.Collectors.System), cfg.Collectors.System.CollectorConfig, "fast")
	add(system.NewNetwork(cfg.Collectors.Network), cfg.Collectors.Network.CollectorConfig, "fast")
	add(diskstats.New(cfg.Collectors.Diskstats), cfg.Collectors.Diskstats.CollectorConfig, "fast")
	add(pressure.New(cfg.Collectors.Pressure), cfg.Collectors.Pressure.CollectorConfig, "fast")
	add(vmstat.New(cfg.Collectors.VMStat), cfg.Collectors.VMStat.CollectorConfig, "fast")
	add(sockstat.New(cfg.Collectors.Sockstat), cfg.Collectors.Sockstat, "fast")
	add(ethtool.New(cfg.Collectors.Ethtool), cfg.Collectors.Ethtool.CollectorConfig, "fast")
	add(netstat.New(cfg.Collectors.Netstat), cfg.Collectors.Netstat.CollectorConfig, "fast")
	add(textfile.New(cfg.Collectors.Textfile), cfg.Collectors.Textfile.CollectorConfig, "slow")
	add(filesystem.New(cfg.Collectors.Filesystem), cfg.Collectors.Filesystem.CollectorConfig, "fast")
	add(checks.New(cfg.Collectors.Checks), cfg.Collectors.Checks.CollectorConfig, "slow")
	add(services.New(cfg.Collectors.Services), cfg.Collectors.Services.CollectorConfig, "slow")
	add(ib.New(cfg.Collectors.IB), cfg.Collectors.IB.CollectorConfig, "fast")
	add(edac.New(cfg.Collectors.EDAC), cfg.Collectors.EDAC, "slow")
	add(pcieaer.New(cfg.Collectors.PCIeAER), cfg.Collectors.PCIeAER.CollectorConfig, "slow")
	add(netdevstats.New(cfg.Collectors.NetdevStats), cfg.Collectors.NetdevStats.CollectorConfig, "slow")
	add(oom.New(cfg.Collectors.OOM), cfg.Collectors.OOM.CollectorConfig, "slow")
	add(gpu.NewNVIDIA(cfg.Collectors.NVIDIA), cfg.Collectors.NVIDIA.CollectorConfig, "fast")
	add(ipmi.New(cfg.Collectors.IPMI), cfg.Collectors.IPMI.CollectorConfig, "slow")
	add(slurm.New(cfg.Collectors.Slurm), cfg.Collectors.Slurm.CollectorConfig, "jobs")
	add(slurmprogram.New(cfg.Collectors.SlurmProgram), cfg.Collectors.SlurmProgram.CollectorConfig, "jobs")
	add(users.New(cfg.Collectors.Users), cfg.Collectors.Users.CollectorConfig, "slow")
	add(gpfs.New(cfg.Collectors.GPFS), cfg.Collectors.GPFS.CollectorConfig, "slow")
}

func Cluster(r *collector.Runner, cfg config.Config) {
	add := func(c collector.Collector, cc config.CollectorConfig, group string) {
		if cc.Enabled {
			r.AddWithGroup(c, cc.Interval.Duration, cc.Timeout.Duration, group)
		}
	}
	addGPFSAPISub := func(c collector.Collector, enabled bool, interval, timeout config.Duration) {
		if cfg.Collectors.GPFSAPI.Enabled && enabled {
			if timeout.Duration == 0 {
				timeout = cfg.Collectors.GPFSAPI.Timeout
			}
			r.AddWithGroup(c, interval.Duration, timeout.Duration, "cluster")
		}
	}

	add(slurmglobal.New(cfg.Collectors.SlurmGlobal), cfg.Collectors.SlurmGlobal.CollectorConfig, "cluster")
	add(slurmacct.New(cfg.Collectors.SlurmAcct), cfg.Collectors.SlurmAcct.CollectorConfig, "cluster")
	add(ibswitch.New(cfg.Collectors.IBSwitch), cfg.Collectors.IBSwitch.CollectorConfig, "cluster")
	add(gpfsapi.NewPerfmon(cfg.Collectors.GPFSAPI), cfg.Collectors.GPFSAPI.CollectorConfig, "cluster")
	addGPFSAPISub(gpfsapi.NewManagement(cfg.Collectors.GPFSAPI), cfg.Collectors.GPFSAPI.Management.Enabled, cfg.Collectors.GPFSAPI.Management.RefreshInterval, cfg.Collectors.GPFSAPI.Management.Timeout)
	addGPFSAPISub(gpfsapi.NewRecoveryGroups(cfg.Collectors.GPFSAPI), cfg.Collectors.GPFSAPI.RecoveryGroups.Enabled, cfg.Collectors.GPFSAPI.RecoveryGroups.RefreshInterval, cfg.Collectors.GPFSAPI.RecoveryGroups.Timeout)
	addGPFSAPISub(gpfsapi.NewPhysicalDisks(cfg.Collectors.GPFSAPI), cfg.Collectors.GPFSAPI.PhysicalDisks.Enabled, cfg.Collectors.GPFSAPI.PhysicalDisks.RefreshInterval, cfg.Collectors.GPFSAPI.PhysicalDisks.Timeout)
	addGPFSAPISub(gpfsapi.NewQuota(cfg.Collectors.GPFSAPI), cfg.Collectors.GPFSAPI.Quota.Enabled, cfg.Collectors.GPFSAPI.Quota.RefreshInterval, cfg.Collectors.GPFSAPI.Quota.Timeout)
	add(services.New(cfg.Collectors.Services), cfg.Collectors.Services.CollectorConfig, "slow")
	add(textfile.New(cfg.Collectors.Textfile), cfg.Collectors.Textfile.CollectorConfig, "slow")
	add(checks.New(cfg.Collectors.Checks), cfg.Collectors.Checks.CollectorConfig, "slow")
}
