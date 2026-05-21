package main

import (
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/exporterapp"
	"node-metrics-exporter/internal/register"
)

func main() {
	exporterapp.Run(exporterapp.Options{
		Name:              "node-metrics-exporter",
		DefaultConfigPath: "configs/exporter.yaml",
		DefaultConfig:     config.Default(),
		Register:          register.Node,
	})
}
