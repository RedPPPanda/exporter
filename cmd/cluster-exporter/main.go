package main

import (
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/exporterapp"
	"node-metrics-exporter/internal/register"
)

func main() {
	exporterapp.Run(exporterapp.Options{
		Name:              "cluster-metrics-exporter",
		DefaultConfigPath: "configs/cluster.yaml",
		DefaultConfig:     config.ClusterDefault(),
		Register:          register.Cluster,
	})
}
