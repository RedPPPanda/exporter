package register

import (
	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/collector/checks"
	"node-metrics-exporter/internal/collector/diskstats"
	"node-metrics-exporter/internal/collector/edac"
	"node-metrics-exporter/internal/collector/ethtool"
	"node-metrics-exporter/internal/collector/filesystem"
	"node-metrics-exporter/internal/collector/gpfsapi"
	"node-metrics-exporter/internal/collector/gpu"
	"node-metrics-exporter/internal/collector/ib"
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
	add := func(c collector.Collector, cc config.CollectorConfig) {
		if cc.Enabled {
			r.Add(c, cc.Interval.Duration, cc.Timeout.Duration)
		}
	}

	add(system.New(cfg.Collectors.System), cfg.Collectors.System.CollectorConfig)
	add(system.NewNetwork(cfg.Collectors.Network), cfg.Collectors.Network.CollectorConfig)
	add(diskstats.New(cfg.Collectors.Diskstats), cfg.Collectors.Diskstats.CollectorConfig)
	add(pressure.New(cfg.Collectors.Pressure), cfg.Collectors.Pressure.CollectorConfig)
	add(vmstat.New(cfg.Collectors.VMStat), cfg.Collectors.VMStat.CollectorConfig)
	add(sockstat.New(cfg.Collectors.Sockstat), cfg.Collectors.Sockstat)
	add(ethtool.New(cfg.Collectors.Ethtool), cfg.Collectors.Ethtool.CollectorConfig)
	add(netstat.New(cfg.Collectors.Netstat), cfg.Collectors.Netstat.CollectorConfig)
	add(textfile.New(cfg.Collectors.Textfile), cfg.Collectors.Textfile.CollectorConfig)
	add(filesystem.New(cfg.Collectors.Filesystem), cfg.Collectors.Filesystem.CollectorConfig)
	add(checks.New(cfg.Collectors.Checks), cfg.Collectors.Checks.CollectorConfig)
	add(services.New(cfg.Collectors.Services), cfg.Collectors.Services.CollectorConfig)
	add(ib.New(cfg.Collectors.IB), cfg.Collectors.IB.CollectorConfig)
	add(edac.New(cfg.Collectors.EDAC), cfg.Collectors.EDAC)
	add(pcieaer.New(cfg.Collectors.PCIeAER), cfg.Collectors.PCIeAER.CollectorConfig)
	add(netdevstats.New(cfg.Collectors.NetdevStats), cfg.Collectors.NetdevStats.CollectorConfig)
	add(oom.New(cfg.Collectors.OOM), cfg.Collectors.OOM.CollectorConfig)
	add(gpu.NewNVIDIA(cfg.Collectors.NVIDIA), cfg.Collectors.NVIDIA.CollectorConfig)
	add(ipmi.New(cfg.Collectors.IPMI), cfg.Collectors.IPMI.CollectorConfig)
	add(slurm.New(cfg.Collectors.Slurm), cfg.Collectors.Slurm.CollectorConfig)
	add(slurmprogram.New(cfg.Collectors.SlurmProgram), cfg.Collectors.SlurmProgram.CollectorConfig)
	add(users.New(cfg.Collectors.Users), cfg.Collectors.Users.CollectorConfig)
}

func Cluster(r *collector.Runner, cfg config.Config) {
	add := func(c collector.Collector, cc config.CollectorConfig) {
		if cc.Enabled {
			r.Add(c, cc.Interval.Duration, cc.Timeout.Duration)
		}
	}

	add(slurmglobal.New(cfg.Collectors.SlurmGlobal), cfg.Collectors.SlurmGlobal.CollectorConfig)
	add(slurmacct.New(cfg.Collectors.SlurmAcct), cfg.Collectors.SlurmAcct.CollectorConfig)
	add(gpfsapi.New(cfg.Collectors.GPFSAPI), cfg.Collectors.GPFSAPI.CollectorConfig)
	add(services.New(cfg.Collectors.Services), cfg.Collectors.Services.CollectorConfig)
	add(textfile.New(cfg.Collectors.Textfile), cfg.Collectors.Textfile.CollectorConfig)
	add(checks.New(cfg.Collectors.Checks), cfg.Collectors.Checks.CollectorConfig)
}
