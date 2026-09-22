package configui

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
	"unsafe"

	"node-metrics-exporter/internal/config"
)

type UI struct {
	path   string
	cfg    config.Config
	reader *bufio.Reader
	dirty  bool
}

func Run(path string, cfg config.Config) error {
	ui := &UI{path: path, cfg: cfg, reader: bufio.NewReader(os.Stdin)}
	return ui.mainMenu()
}

func EditWithEditor(path string) error {
	if _, err := os.Stat(path); os.IsNotExist(err) {
		if err := config.WriteDefault(path, false); err != nil {
			return err
		}
	}
	editor := os.Getenv("EDITOR")
	if editor == "" {
		editor = "vi"
	}
	cmd := exec.Command(editor, path)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return err
	}
	_, err := config.Load(path)
	return err
}

func (ui *UI) mainMenu() error {
	for {
		ui.clear()
		fmt.Println("Node Metrics Exporter 配置")
		fmt.Println()
		fmt.Printf("配置文件: %s\n", ui.path)
		fmt.Printf("修改状态: %s\n", yesNo(ui.dirty))
		fmt.Println()
		fmt.Println("1. server")
		fmt.Println("2. metrics")
		fmt.Println("3. collectors.system")
		fmt.Println("4. collectors.network")
		fmt.Println("5. collectors.diskstats")
		fmt.Println("6. collectors.pressure")
		fmt.Println("7. collectors.vmstat")
		fmt.Println("8. collectors.sockstat")
		fmt.Println("9. collectors.ethtool")
		fmt.Println("10. collectors.netstat")
		fmt.Println("11. collectors.textfile")
		fmt.Println("12. collectors.filesystem")
		fmt.Println("13. collectors.checks")
		fmt.Println("14. collectors.services")
		fmt.Println("15. collectors.ib")
		fmt.Println("16. collectors.edac")
		fmt.Println("17. collectors.pcie_aer")
		fmt.Println("18. collectors.netdev_stats")
		fmt.Println("19. collectors.oom")
		fmt.Println("20. collectors.nvidia")
		fmt.Println("21. collectors.ipmi")
		fmt.Println("22. collectors.slurm")
		fmt.Println("23. collectors.slurm_program")
		fmt.Println("24. collectors.slurm_global")
		fmt.Println("25. collectors.slurm_acct")
		fmt.Println("26. collectors.ib_switch_ports")
		fmt.Println("27. collectors.gpfs_api")
		fmt.Println("28. collectors.users")
		fmt.Println("29. collectors.gpfs")
		fmt.Println()
		fmt.Println("p. 打印当前配置")
		fmt.Println("s. 保存")
		fmt.Println("q. 退出")
		choice := ui.prompt("选择")
		switch choice {
		case "1":
			ui.editServer()
		case "2":
			ui.editMetrics()
		case "3":
			ui.editCollector("collectors.system", &ui.cfg.Collectors.System.CollectorConfig)
		case "4":
			ui.editNetwork()
		case "5":
			ui.editDiskstats()
		case "6":
			ui.editPressure()
		case "7":
			ui.editVMStat()
		case "8":
			ui.editCollector("collectors.sockstat", &ui.cfg.Collectors.Sockstat)
		case "9":
			ui.editEthtool()
		case "10":
			ui.editNetstat()
		case "11":
			ui.editTextfile()
		case "12":
			ui.editFilesystem()
		case "13":
			ui.editChecks()
		case "14":
			ui.editServices()
		case "15":
			ui.editIB()
		case "16":
			ui.editCollector("collectors.edac", &ui.cfg.Collectors.EDAC)
		case "17":
			ui.editPCIeAER()
		case "18":
			ui.editNetdevStats()
		case "19":
			ui.editOOM()
		case "20":
			ui.editNVIDIA()
		case "21":
			ui.editIPMI()
		case "22":
			ui.editSlurm()
		case "23":
			ui.editSlurmProgram()
		case "24":
			ui.editSlurmGlobal()
		case "25":
			ui.editSlurmAcct()
		case "26":
			ui.editIBSwitch()
		case "27":
			ui.editGPFSAPI()
		case "28":
			ui.editUsers()
		case "29":
			ui.editGPFS()
		case "p":
			ui.printConfig()
		case "s":
			if err := ui.save(); err != nil {
				ui.message("保存失败: " + err.Error())
			} else {
				ui.message("保存成功")
			}
		case "q":
			if ui.dirty && !ui.confirm("有未保存修改，确认退出") {
				continue
			}
			return nil
		default:
			ui.message("无效选择")
		}
	}
}

func (ui *UI) editGPFS() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.GPFS
		fmt.Println("collectors.gpfs")
		fmt.Println("1. 通用参数")
		fmt.Println("2. command:", c.Command)
		fmt.Println("3. filesystems:", strings.Join(c.Filesystems, ", "))
		fmt.Println("4. collect_fs_io:", yesNo(c.CollectFSIO))
		fmt.Println("5. collect_loc_io:", yesNo(c.CollectLocIO))
		fmt.Println("6. include_mmpmon_node_label:", yesNo(c.IncludeMMPMonNodeLabel))
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.gpfs", &c.CollectorConfig)
		case "2":
			c.Command = ui.promptDefault("command", c.Command)
			ui.dirty = true
		case "3":
			ui.editStringList("filesystems", &c.Filesystems)
		case "4":
			c.CollectFSIO = ui.promptBool("collect_fs_io", c.CollectFSIO)
			ui.dirty = true
		case "5":
			c.CollectLocIO = ui.promptBool("collect_loc_io", c.CollectLocIO)
			ui.dirty = true
		case "6":
			c.IncludeMMPMonNodeLabel = ui.promptBool("include_mmpmon_node_label", c.IncludeMMPMonNodeLabel)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editServices() {
	for {
		ui.clear()
		fmt.Println("collectors.services")
		fmt.Println("1. 通用参数")
		fmt.Println("2. names:", strings.Join(ui.cfg.Collectors.Services.Names, ", "))
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.services", &ui.cfg.Collectors.Services.CollectorConfig)
		case "2":
			ui.editStringList("names", &ui.cfg.Collectors.Services.Names)
		case "b":
			return
		}
	}
}

func (ui *UI) editIB() {
	for {
		ui.clear()
		fmt.Println("collectors.ib")
		fmt.Println("1. 通用参数")
		fmt.Println("2. prefer:", ui.cfg.Collectors.IB.Prefer)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.ib", &ui.cfg.Collectors.IB.CollectorConfig)
		case "2":
			ui.cfg.Collectors.IB.Prefer = ui.promptDefault("prefer (auto/sysfs/tools/net)", ui.cfg.Collectors.IB.Prefer)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editPCIeAER() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.PCIeAER
		fmt.Println("collectors.pcie_aer")
		fmt.Println("1. 通用参数")
		fmt.Println("2. roots")
		fmt.Println("3. max_walk_depth:", c.MaxWalkDepth)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.pcie_aer", &c.CollectorConfig)
		case "2":
			ui.editStringList("roots", &c.Roots)
		case "3":
			c.MaxWalkDepth = int(ui.promptInt64("max_walk_depth", int64(c.MaxWalkDepth)))
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editNetdevStats() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.NetdevStats
		fmt.Println("collectors.netdev_stats")
		fmt.Println("1. 通用参数")
		fmt.Println("2. exclude_interfaces")
		fmt.Println("3. include_stats")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.netdev_stats", &c.CollectorConfig)
		case "2":
			ui.editStringList("exclude_interfaces", &c.ExcludeInterfaces)
		case "3":
			ui.editStringList("include_stats", &c.IncludeStats)
		case "b":
			return
		}
	}
}

func (ui *UI) editOOM() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.OOM
		fmt.Println("collectors.oom")
		fmt.Println("1. 通用参数")
		fmt.Println("2. sources")
		fmt.Println("3. journal_command:", c.JournalCommand)
		fmt.Println("4. dmesg_command:", c.DmesgCommand)
		fmt.Println("5. since:", c.Since)
		fmt.Println("6. include_messages:", c.IncludeMessages)
		fmt.Println("7. max_messages:", c.MaxMessages)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.oom", &c.CollectorConfig)
		case "2":
			ui.editStringList("sources", &c.Sources)
		case "3":
			c.JournalCommand = ui.promptDefault("journal_command", c.JournalCommand)
			ui.dirty = true
		case "4":
			c.DmesgCommand = ui.promptDefault("dmesg_command", c.DmesgCommand)
			ui.dirty = true
		case "5":
			c.Since = ui.promptDefault("since", c.Since)
			ui.dirty = true
		case "6":
			c.IncludeMessages = ui.promptBool("include_messages", c.IncludeMessages)
			ui.dirty = true
		case "7":
			c.MaxMessages = int(ui.promptInt64("max_messages", int64(c.MaxMessages)))
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editServer() {
	for {
		ui.clear()
		fmt.Println("server")
		fmt.Println("1. listen:", ui.cfg.Server.Listen)
		fmt.Println("2. metrics_path:", ui.cfg.Server.MetricsPath)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.cfg.Server.Listen = ui.promptDefault("listen", ui.cfg.Server.Listen)
			ui.dirty = true
		case "2":
			ui.cfg.Server.MetricsPath = ui.promptDefault("metrics_path", ui.cfg.Server.MetricsPath)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editMetrics() {
	for {
		ui.clear()
		fmt.Println("metrics")
		fmt.Println("1. prefix:", ui.cfg.Metrics.Prefix)
		fmt.Println("2. groups")
		ui.printMetricGroups("   ")
		fmt.Println("3. endpoints")
		for i, endpoint := range ui.cfg.Metrics.Endpoints {
			fmt.Printf("   %d. %s groups=[%s] collectors=[%s]\n",
				i+1,
				endpoint.Path,
				strings.Join(endpoint.Groups, ","),
				strings.Join(endpoint.Collectors, ","),
			)
		}
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.cfg.Metrics.Prefix = ui.promptDefault("prefix", ui.cfg.Metrics.Prefix)
			ui.dirty = true
		case "2":
			ui.editMetricsGroups()
		case "3":
			ui.editMetricsEndpoints()
		case "b":
			return
		}
	}
}

func (ui *UI) editMetricsGroups() {
	if ui.cfg.Metrics.Groups == nil {
		ui.cfg.Metrics.Groups = map[string][]string{}
	}
	for {
		ui.clear()
		fmt.Println("metrics.groups")
		keys := sortedStringSliceMapKeys(ui.cfg.Metrics.Groups)
		for i, key := range keys {
			fmt.Printf("%d. %s=[%s]\n", i+1, key, strings.Join(ui.cfg.Metrics.Groups[key], ","))
		}
		fmt.Println()
		fmt.Println("a. 添加")
		fmt.Println("e. 编辑")
		fmt.Println("d. 删除")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "a":
			key := ui.prompt("group name")
			if key != "" {
				ui.cfg.Metrics.Groups[key] = parseCSV(ui.prompt("collectors, comma-separated"))
				ui.dirty = true
			}
		case "e":
			idx := ui.promptIndex(len(keys))
			if idx >= 0 {
				oldKey := keys[idx]
				newKey := ui.promptDefault("group name", oldKey)
				values := append([]string(nil), ui.cfg.Metrics.Groups[oldKey]...)
				if newKey != oldKey {
					delete(ui.cfg.Metrics.Groups, oldKey)
				}
				ui.cfg.Metrics.Groups[newKey] = values
				ui.editStringList("collectors in "+newKey, &values)
				ui.cfg.Metrics.Groups[newKey] = values
				ui.dirty = true
			}
		case "d":
			idx := ui.promptIndex(len(keys))
			if idx >= 0 && ui.confirm("确认删除") {
				delete(ui.cfg.Metrics.Groups, keys[idx])
				ui.dirty = true
			}
		case "b":
			return
		}
	}
}

func (ui *UI) printMetricGroups(prefix string) {
	keys := sortedStringSliceMapKeys(ui.cfg.Metrics.Groups)
	for _, key := range keys {
		fmt.Printf("%s%s=[%s]\n", prefix, key, strings.Join(ui.cfg.Metrics.Groups[key], ","))
	}
}

func (ui *UI) editMetricsEndpoints() {
	for {
		ui.clear()
		fmt.Println("metrics.endpoints")
		for i, endpoint := range ui.cfg.Metrics.Endpoints {
			fmt.Printf("%d. %s groups=[%s] collectors=[%s]\n",
				i+1,
				endpoint.Path,
				strings.Join(endpoint.Groups, ","),
				strings.Join(endpoint.Collectors, ","),
			)
		}
		fmt.Println()
		fmt.Println("a. 添加")
		fmt.Println("e. 编辑")
		fmt.Println("d. 删除")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "a":
			endpoint := config.MetricsEndpointConfig{
				Path: ui.promptDefault("path", "/metrics/custom"),
			}
			if endpoint.Path != "" {
				endpoint.Groups = parseCSV(ui.prompt("groups, comma-separated"))
				endpoint.Collectors = parseCSV(ui.prompt("collectors, comma-separated"))
				ui.cfg.Metrics.Endpoints = append(ui.cfg.Metrics.Endpoints, endpoint)
				ui.dirty = true
			}
		case "e":
			idx := ui.promptIndex(len(ui.cfg.Metrics.Endpoints))
			if idx >= 0 {
				ui.editMetricsEndpoint(idx)
			}
		case "d":
			idx := ui.promptIndex(len(ui.cfg.Metrics.Endpoints))
			if idx >= 0 && ui.confirm("确认删除") {
				ui.cfg.Metrics.Endpoints = append(ui.cfg.Metrics.Endpoints[:idx], ui.cfg.Metrics.Endpoints[idx+1:]...)
				ui.dirty = true
			}
		case "b":
			return
		}
	}
}

func (ui *UI) editMetricsEndpoint(idx int) {
	for {
		ui.clear()
		endpoint := &ui.cfg.Metrics.Endpoints[idx]
		fmt.Println("metrics.endpoints[]")
		fmt.Println("1. path:", endpoint.Path)
		fmt.Println("2. groups:", strings.Join(endpoint.Groups, ", "))
		fmt.Println("3. collectors:", strings.Join(endpoint.Collectors, ", "))
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			endpoint.Path = ui.promptDefault("path", endpoint.Path)
			ui.dirty = true
		case "2":
			ui.editStringList("groups", &endpoint.Groups)
		case "3":
			ui.editStringList("collectors", &endpoint.Collectors)
		case "b":
			return
		}
	}
}

func (ui *UI) editCollector(title string, cc *config.CollectorConfig) {
	for {
		ui.clear()
		fmt.Println(title)
		fmt.Println("1. enabled:", cc.Enabled)
		fmt.Println("2. interval:", cc.Interval.Duration)
		fmt.Println("3. timeout:", cc.Timeout.Duration)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			cc.Enabled = ui.promptBool("enabled", cc.Enabled)
			ui.dirty = true
		case "2":
			cc.Interval.Duration = ui.promptDuration("interval", cc.Interval.Duration)
			ui.dirty = true
		case "3":
			cc.Timeout.Duration = ui.promptDuration("timeout", cc.Timeout.Duration)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editNetwork() {
	for {
		ui.clear()
		fmt.Println("collectors.network")
		fmt.Println("1. 通用参数")
		fmt.Println("2. exclude_interfaces:", strings.Join(ui.cfg.Collectors.Network.ExcludeInterfaces, ", "))
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.network", &ui.cfg.Collectors.Network.CollectorConfig)
		case "2":
			ui.editStringList("exclude_interfaces", &ui.cfg.Collectors.Network.ExcludeInterfaces)
		case "b":
			return
		}
	}
}

func (ui *UI) editDiskstats() {
	for {
		ui.clear()
		fmt.Println("collectors.diskstats")
		fmt.Println("1. 通用参数")
		fmt.Println("2. include_devices")
		fmt.Println("3. exclude_devices")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.diskstats", &ui.cfg.Collectors.Diskstats.CollectorConfig)
		case "2":
			ui.editStringList("include_devices", &ui.cfg.Collectors.Diskstats.IncludeDevices)
		case "3":
			ui.editStringList("exclude_devices", &ui.cfg.Collectors.Diskstats.ExcludeDevices)
		case "b":
			return
		}
	}
}

func (ui *UI) editPressure() {
	for {
		ui.clear()
		fmt.Println("collectors.pressure")
		fmt.Println("1. 通用参数")
		fmt.Println("2. resources")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.pressure", &ui.cfg.Collectors.Pressure.CollectorConfig)
		case "2":
			ui.editStringList("resources", &ui.cfg.Collectors.Pressure.Resources)
		case "b":
			return
		}
	}
}

func (ui *UI) editVMStat() {
	for {
		ui.clear()
		fmt.Println("collectors.vmstat")
		fmt.Println("1. 通用参数")
		fmt.Println("2. fields")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.vmstat", &ui.cfg.Collectors.VMStat.CollectorConfig)
		case "2":
			ui.editStringList("fields", &ui.cfg.Collectors.VMStat.Fields)
		case "b":
			return
		}
	}
}

func (ui *UI) editEthtool() {
	for {
		ui.clear()
		e := &ui.cfg.Collectors.Ethtool
		fmt.Println("collectors.ethtool")
		fmt.Println("1. 通用参数")
		fmt.Println("2. command:", e.Command)
		fmt.Println("3. exclude_interfaces")
		fmt.Println("4. collect_stats:", e.CollectStats)
		fmt.Println("5. include_stats")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.ethtool", &e.CollectorConfig)
		case "2":
			e.Command = ui.promptDefault("command", e.Command)
			ui.dirty = true
		case "3":
			ui.editStringList("exclude_interfaces", &e.ExcludeInterfaces)
		case "4":
			e.CollectStats = ui.promptBool("collect_stats", e.CollectStats)
			ui.dirty = true
		case "5":
			ui.editStringList("include_stats", &e.IncludeStats)
		case "b":
			return
		}
	}
}

func (ui *UI) editNetstat() {
	for {
		ui.clear()
		fmt.Println("collectors.netstat")
		fmt.Println("1. 通用参数")
		fmt.Println("2. fields")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.netstat", &ui.cfg.Collectors.Netstat.CollectorConfig)
		case "2":
			ui.editStringList("fields", &ui.cfg.Collectors.Netstat.Fields)
		case "b":
			return
		}
	}
}

func (ui *UI) editTextfile() {
	for {
		ui.clear()
		fmt.Println("collectors.textfile")
		fmt.Println("1. 通用参数")
		fmt.Println("2. directories")
		fmt.Println("3. max_file_size_bytes:", ui.cfg.Collectors.Textfile.MaxFileSizeBytes)
		fmt.Println("4. include_metrics")
		fmt.Println("5. exclude_metrics")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.textfile", &ui.cfg.Collectors.Textfile.CollectorConfig)
		case "2":
			ui.editStringList("directories", &ui.cfg.Collectors.Textfile.Directories)
		case "3":
			ui.cfg.Collectors.Textfile.MaxFileSizeBytes = ui.promptInt64("max_file_size_bytes", ui.cfg.Collectors.Textfile.MaxFileSizeBytes)
			ui.dirty = true
		case "4":
			ui.editStringList("include_metrics", &ui.cfg.Collectors.Textfile.IncludeMetrics)
		case "5":
			ui.editStringList("exclude_metrics", &ui.cfg.Collectors.Textfile.ExcludeMetrics)
		case "b":
			return
		}
	}
}

func (ui *UI) editFilesystem() {
	for {
		ui.clear()
		fmt.Println("collectors.filesystem")
		fmt.Println("1. 通用参数")
		fmt.Println("2. exclude_fstypes")
		fmt.Println("3. exclude_mountpoints")
		fmt.Println("4. expected_mountpoints")
		fmt.Println("5. health_check_mountpoints")
		fmt.Println("6. check_all_mounts_health:", ui.cfg.Collectors.Filesystem.CheckAllMountsHealth)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.filesystem", &ui.cfg.Collectors.Filesystem.CollectorConfig)
		case "2":
			ui.editStringList("exclude_fstypes", &ui.cfg.Collectors.Filesystem.ExcludeFSTypes)
		case "3":
			ui.editStringList("exclude_mountpoints", &ui.cfg.Collectors.Filesystem.ExcludeMountpoints)
		case "4":
			ui.editStringList("expected_mountpoints", &ui.cfg.Collectors.Filesystem.ExpectedMountpoints)
		case "5":
			ui.editStringList("health_check_mountpoints", &ui.cfg.Collectors.Filesystem.HealthCheckMountpoints)
		case "6":
			ui.cfg.Collectors.Filesystem.CheckAllMountsHealth = ui.promptBool("check_all_mounts_health", ui.cfg.Collectors.Filesystem.CheckAllMountsHealth)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editChecks() {
	for {
		ui.clear()
		fmt.Println("collectors.checks")
		fmt.Println("1. 通用参数")
		fmt.Println("2. files")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.checks", &ui.cfg.Collectors.Checks.CollectorConfig)
		case "2":
			ui.editFiles()
		case "b":
			return
		}
	}
}

func (ui *UI) editNVIDIA() {
	for {
		ui.clear()
		n := &ui.cfg.Collectors.NVIDIA
		fmt.Println("collectors.nvidia")
		fmt.Println("1. 通用参数")
		fmt.Println("2. command:", n.Command)
		fmt.Println("3. profile:", n.Profile)
		fmt.Println("4. collect_processes:", n.CollectProcesses)
		fmt.Println("5. include_user_label:", n.IncludeUserLabel)
		fmt.Println("6. uid_lookup_command:", n.UIDLookupCommand)
		fmt.Println("7. uid_cache_ttl:", n.UIDCacheTTL.Duration)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.nvidia", &n.CollectorConfig)
		case "2":
			n.Command = ui.promptDefault("command", n.Command)
			ui.dirty = true
		case "3":
			n.Profile = ui.promptDefault("profile (basic/extended)", n.Profile)
			ui.dirty = true
		case "4":
			n.CollectProcesses = ui.promptBool("collect_processes", n.CollectProcesses)
			ui.dirty = true
		case "5":
			n.IncludeUserLabel = ui.promptBool("include_user_label", n.IncludeUserLabel)
			ui.dirty = true
		case "6":
			n.UIDLookupCommand = ui.promptDefault("uid_lookup_command", n.UIDLookupCommand)
			ui.dirty = true
		case "7":
			n.UIDCacheTTL.Duration = ui.promptDuration("uid_cache_ttl", n.UIDCacheTTL.Duration)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editIPMI() {
	for {
		ui.clear()
		fmt.Println("collectors.ipmi")
		fmt.Println("1. 通用参数")
		fmt.Println("2. command:", ui.cfg.Collectors.IPMI.Command)
		fmt.Println("3. mode:", ui.cfg.Collectors.IPMI.Mode)
		fmt.Println("4. include_sensors")
		fmt.Println("5. exclude_sensors")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.ipmi", &ui.cfg.Collectors.IPMI.CollectorConfig)
		case "2":
			ui.cfg.Collectors.IPMI.Command = ui.promptDefault("command", ui.cfg.Collectors.IPMI.Command)
			ui.dirty = true
		case "3":
			ui.cfg.Collectors.IPMI.Mode = ui.promptDefault("mode", ui.cfg.Collectors.IPMI.Mode)
			ui.dirty = true
		case "4":
			ui.editStringList("include_sensors", &ui.cfg.Collectors.IPMI.IncludeSensors)
		case "5":
			ui.editStringList("exclude_sensors", &ui.cfg.Collectors.IPMI.ExcludeSensors)
		case "b":
			return
		}
	}
}

func (ui *UI) editSlurm() {
	for {
		ui.clear()
		s := &ui.cfg.Collectors.Slurm
		fmt.Println("collectors.slurm")
		fmt.Println("1. 通用参数")
		fmt.Println("2. scontrol:", s.Scontrol)
		fmt.Println("3. squeue:", s.Squeue)
		fmt.Println("4. node_name:", s.NodeName)
		fmt.Println("5. scheduler_enabled:", s.SchedulerEnabled)
		fmt.Println("6. scheduler_refresh_interval:", s.SchedulerRefreshInterval.Duration)
		fmt.Println("7. collect_processes:", s.CollectProcesses)
		fmt.Println("8. include_user_label:", s.IncludeUserLabel)
		fmt.Println("9. process_discovery.methods")
		fmt.Println("10. cgroup")
		fmt.Println("11. user_resolve")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.slurm", &s.CollectorConfig)
		case "2":
			s.Scontrol = ui.promptDefault("scontrol", s.Scontrol)
			ui.dirty = true
		case "3":
			s.Squeue = ui.promptDefault("squeue", s.Squeue)
			ui.dirty = true
		case "4":
			s.NodeName = ui.promptDefault("node_name", s.NodeName)
			ui.dirty = true
		case "5":
			s.SchedulerEnabled = ui.promptBool("scheduler_enabled", s.SchedulerEnabled)
			ui.dirty = true
		case "6":
			s.SchedulerRefreshInterval.Duration = ui.promptDuration("scheduler_refresh_interval", s.SchedulerRefreshInterval.Duration)
			ui.dirty = true
		case "7":
			s.CollectProcesses = ui.promptBool("collect_processes", s.CollectProcesses)
			ui.dirty = true
		case "8":
			s.IncludeUserLabel = ui.promptBool("include_user_label", s.IncludeUserLabel)
			ui.dirty = true
		case "9":
			ui.editStringList("methods", &s.ProcessDiscovery.Methods)
		case "10":
			ui.editSlurmCgroup()
		case "11":
			ui.editSlurmUserResolve()
		case "b":
			return
		}
	}
}

func (ui *UI) editSlurmCgroup() {
	for {
		ui.clear()
		cg := &ui.cfg.Collectors.Slurm.Cgroup
		fmt.Println("collectors.slurm.cgroup")
		fmt.Println("1. enabled:", cg.Enabled)
		fmt.Println("2. roots")
		fmt.Println("3. max_walk_depth:", cg.MaxWalkDepth)
		fmt.Println("4. job_dir_patterns")
		fmt.Println("5. proc_file_patterns")
		fmt.Println("6. memory_current_files")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			cg.Enabled = ui.promptBool("enabled", cg.Enabled)
			ui.dirty = true
		case "2":
			ui.editStringList("roots", &cg.Roots)
		case "3":
			cg.MaxWalkDepth = int(ui.promptInt64("max_walk_depth", int64(cg.MaxWalkDepth)))
			ui.dirty = true
		case "4":
			ui.editStringList("job_dir_patterns", &cg.JobDirPatterns)
		case "5":
			ui.editStringList("proc_file_patterns", &cg.ProcFilePatterns)
		case "6":
			ui.editStringList("memory_current_files", &cg.MemoryCurrentFiles)
		case "b":
			return
		}
	}
}

func (ui *UI) editSlurmUserResolve() {
	for {
		ui.clear()
		r := &ui.cfg.Collectors.Slurm.UserResolve
		fmt.Println("collectors.slurm.user_resolve")
		fmt.Println("1. enabled:", r.Enabled)
		fmt.Println("2. refresh_interval:", r.RefreshInterval.Duration)
		fmt.Println("3. job_user_cache_ttl:", r.JobUserCacheTTL.Duration)
		fmt.Println("4. uid_cache_ttl:", r.UIDCacheTTL.Duration)
		fmt.Println("5. uid_negative_cache_ttl:", r.UIDNegativeCacheTTL.Duration)
		fmt.Println("6. uid_lookup_command:", r.UIDLookupCommand)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			r.Enabled = ui.promptBool("enabled", r.Enabled)
			ui.dirty = true
		case "2":
			r.RefreshInterval.Duration = ui.promptDuration("refresh_interval", r.RefreshInterval.Duration)
			ui.dirty = true
		case "3":
			r.JobUserCacheTTL.Duration = ui.promptDuration("job_user_cache_ttl", r.JobUserCacheTTL.Duration)
			ui.dirty = true
		case "4":
			r.UIDCacheTTL.Duration = ui.promptDuration("uid_cache_ttl", r.UIDCacheTTL.Duration)
			ui.dirty = true
		case "5":
			r.UIDNegativeCacheTTL.Duration = ui.promptDuration("uid_negative_cache_ttl", r.UIDNegativeCacheTTL.Duration)
			ui.dirty = true
		case "6":
			r.UIDLookupCommand = ui.promptDefault("uid_lookup_command", r.UIDLookupCommand)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editSlurmProgram() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.SlurmProgram
		fmt.Println("collectors.slurm_program")
		fmt.Println("1. 通用参数")
		fmt.Println("2. include_user_label:", c.IncludeUserLabel)
		fmt.Println("3. include_job_info:", c.IncludeJobInfo)
		fmt.Println("4. include_process_info:", c.IncludeProcessInfo)
		fmt.Println("5. max_processes_per_job:", c.MaxProcessesPerJob)
		fmt.Println("6. squeue:", c.Squeue)
		fmt.Println("7. scontrol:", c.Scontrol)
		fmt.Println("8. node_name:", c.NodeName)
		fmt.Println("9. scheduler_enabled:", c.SchedulerEnabled)
		fmt.Println("10. scontrol_fallback:", c.ScontrolFallback)
		fmt.Println("11. scontrol_cache_ttl:", c.ScontrolCacheTTL.Duration)
		fmt.Println("12. scontrol_retry_ttl:", c.ScontrolRetryTTL.Duration)
		fmt.Println("13. fallback_uid_min:", c.FallbackUIDMin)
		fmt.Println("14. fallback_uid_max:", c.FallbackUIDMax)
		fmt.Println("15. exclude_users:", strings.Join(c.ExcludeUsers, ", "))
		fmt.Println("16. exclude_uids:", formatIntList(c.ExcludeUIDs))
		fmt.Println("17. states")
		fmt.Println("18. cgroup")
		fmt.Println("19. rules.ignore_bases")
		fmt.Println("20. rules.exact")
		fmt.Println("21. rules.regex")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.slurm_program", &c.CollectorConfig)
		case "2":
			c.IncludeUserLabel = ui.promptBool("include_user_label", c.IncludeUserLabel)
			ui.dirty = true
		case "3":
			c.IncludeJobInfo = ui.promptBool("include_job_info", c.IncludeJobInfo)
			ui.dirty = true
		case "4":
			c.IncludeProcessInfo = ui.promptBool("include_process_info", c.IncludeProcessInfo)
			ui.dirty = true
		case "5":
			c.MaxProcessesPerJob = int(ui.promptInt64("max_processes_per_job", int64(c.MaxProcessesPerJob)))
			ui.dirty = true
		case "6":
			c.Squeue = ui.promptDefault("squeue", c.Squeue)
			ui.dirty = true
		case "7":
			c.Scontrol = ui.promptDefault("scontrol", c.Scontrol)
			ui.dirty = true
		case "8":
			c.NodeName = ui.promptDefault("node_name", c.NodeName)
			ui.dirty = true
		case "9":
			c.SchedulerEnabled = ui.promptBool("scheduler_enabled", c.SchedulerEnabled)
			ui.dirty = true
		case "10":
			c.ScontrolFallback = ui.promptBool("scontrol_fallback", c.ScontrolFallback)
			ui.dirty = true
		case "11":
			c.ScontrolCacheTTL.Duration = ui.promptDuration("scontrol_cache_ttl", c.ScontrolCacheTTL.Duration)
			ui.dirty = true
		case "12":
			c.ScontrolRetryTTL.Duration = ui.promptDuration("scontrol_retry_ttl", c.ScontrolRetryTTL.Duration)
			ui.dirty = true
		case "13":
			c.FallbackUIDMin = int(ui.promptInt64("fallback_uid_min", int64(c.FallbackUIDMin)))
			ui.dirty = true
		case "14":
			c.FallbackUIDMax = int(ui.promptInt64("fallback_uid_max", int64(c.FallbackUIDMax)))
			ui.dirty = true
		case "15":
			ui.editStringList("exclude_users", &c.ExcludeUsers)
		case "16":
			ui.editIntList("exclude_uids", &c.ExcludeUIDs)
		case "17":
			ui.editStringList("states", &c.States)
		case "18":
			ui.editSlurmProgramCgroup()
		case "19":
			ui.editStringList("ignore_bases", &c.Rules.IgnoreBases)
		case "20":
			ui.editStringMap("rules.exact", &c.Rules.Exact)
		case "21":
			ui.editSlurmProgramRegexRules()
		case "b":
			return
		}
	}
}

func (ui *UI) editSlurmProgramRegexRules() {
	for {
		ui.clear()
		fmt.Println("collectors.slurm_program.rules.regex")
		for i, rule := range ui.cfg.Collectors.SlurmProgram.Rules.Regex {
			fmt.Printf("%d. pattern=%s program=%s\n", i+1, rule.Pattern, rule.Program)
		}
		fmt.Println()
		fmt.Println("a. 添加")
		fmt.Println("e. 编辑")
		fmt.Println("d. 删除")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "a":
			pattern := ui.prompt("pattern")
			program := ui.prompt("program")
			if pattern != "" && program != "" {
				ui.cfg.Collectors.SlurmProgram.Rules.Regex = append(ui.cfg.Collectors.SlurmProgram.Rules.Regex, config.SlurmProgramRegexRule{Pattern: pattern, Program: program})
				ui.dirty = true
			}
		case "e":
			idx := ui.promptIndex(len(ui.cfg.Collectors.SlurmProgram.Rules.Regex))
			if idx >= 0 {
				rule := &ui.cfg.Collectors.SlurmProgram.Rules.Regex[idx]
				rule.Pattern = ui.promptDefault("pattern", rule.Pattern)
				rule.Program = ui.promptDefault("program", rule.Program)
				ui.dirty = true
			}
		case "d":
			idx := ui.promptIndex(len(ui.cfg.Collectors.SlurmProgram.Rules.Regex))
			if idx >= 0 && ui.confirm("确认删除") {
				rules := ui.cfg.Collectors.SlurmProgram.Rules.Regex
				ui.cfg.Collectors.SlurmProgram.Rules.Regex = append(rules[:idx], rules[idx+1:]...)
				ui.dirty = true
			}
		case "b":
			return
		}
	}
}

func (ui *UI) editSlurmProgramCgroup() {
	for {
		ui.clear()
		cg := &ui.cfg.Collectors.SlurmProgram.Cgroup
		fmt.Println("collectors.slurm_program.cgroup")
		fmt.Println("1. enabled:", cg.Enabled)
		fmt.Println("2. roots")
		fmt.Println("3. max_walk_depth:", cg.MaxWalkDepth)
		fmt.Println("4. job_dir_patterns")
		fmt.Println("5. proc_file_patterns")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			cg.Enabled = ui.promptBool("enabled", cg.Enabled)
			ui.dirty = true
		case "2":
			ui.editStringList("roots", &cg.Roots)
		case "3":
			cg.MaxWalkDepth = int(ui.promptInt64("max_walk_depth", int64(cg.MaxWalkDepth)))
			ui.dirty = true
		case "4":
			ui.editStringList("job_dir_patterns", &cg.JobDirPatterns)
		case "5":
			ui.editStringList("proc_file_patterns", &cg.ProcFilePatterns)
		case "b":
			return
		}
	}
}

func (ui *UI) editSlurmGlobal() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.SlurmGlobal
		fmt.Println("collectors.slurm_global")
		fmt.Println("1. 通用参数")
		fmt.Println("2. scontrol:", c.Scontrol)
		fmt.Println("3. squeue:", c.Squeue)
		fmt.Println("4. include_jobs:", c.IncludeJobs)
		fmt.Println("5. include_nodes:", c.IncludeNodes)
		fmt.Println("6. include_job_nodes:", c.IncludeJobNodes)
		fmt.Println("7. job_node_cache_ttl:", c.JobNodeCacheTTL.Duration)
		fmt.Println("8. job_node_failed_retry_ttl:", c.JobNodeFailedRetryTTL.Duration)
		fmt.Println("9. job_node_retain_ttl:", c.JobNodeRetainTTL.Duration)
		fmt.Println("10. include_job_detail_paths:", c.IncludeJobDetailPaths)
		fmt.Println("11. job_detail_cache_ttl:", c.JobDetailCacheTTL.Duration)
		fmt.Println("12. job_detail_failed_retry_ttl:", c.JobDetailFailedRetryTTL.Duration)
		fmt.Println("13. job_detail_cache_path:", c.JobDetailCachePath)
		fmt.Println("14. job_detail_path_labels")
		fmt.Println("15. states")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.slurm_global", &c.CollectorConfig)
		case "2":
			c.Scontrol = ui.promptDefault("scontrol", c.Scontrol)
			ui.dirty = true
		case "3":
			c.Squeue = ui.promptDefault("squeue", c.Squeue)
			ui.dirty = true
		case "4":
			c.IncludeJobs = ui.promptBool("include_jobs", c.IncludeJobs)
			ui.dirty = true
		case "5":
			c.IncludeNodes = ui.promptBool("include_nodes", c.IncludeNodes)
			ui.dirty = true
		case "6":
			c.IncludeJobNodes = ui.promptBool("include_job_nodes", c.IncludeJobNodes)
			ui.dirty = true
		case "7":
			c.JobNodeCacheTTL.Duration = ui.promptDuration("job_node_cache_ttl", c.JobNodeCacheTTL.Duration)
			ui.dirty = true
		case "8":
			c.JobNodeFailedRetryTTL.Duration = ui.promptDuration("job_node_failed_retry_ttl", c.JobNodeFailedRetryTTL.Duration)
			ui.dirty = true
		case "9":
			c.JobNodeRetainTTL.Duration = ui.promptDuration("job_node_retain_ttl", c.JobNodeRetainTTL.Duration)
			ui.dirty = true
		case "10":
			c.IncludeJobDetailPaths = ui.promptBool("include_job_detail_paths", c.IncludeJobDetailPaths)
			ui.dirty = true
		case "11":
			c.JobDetailCacheTTL.Duration = ui.promptDuration("job_detail_cache_ttl", c.JobDetailCacheTTL.Duration)
			ui.dirty = true
		case "12":
			c.JobDetailFailedRetryTTL.Duration = ui.promptDuration("job_detail_failed_retry_ttl", c.JobDetailFailedRetryTTL.Duration)
			ui.dirty = true
		case "13":
			c.JobDetailCachePath = ui.promptDefault("job_detail_cache_path", c.JobDetailCachePath)
			ui.dirty = true
		case "14":
			ui.editStringList("job_detail_path_labels", &c.JobDetailPathLabels)
		case "15":
			ui.editStringList("states", &c.States)
		case "b":
			return
		}
	}
}

func (ui *UI) editSlurmAcct() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.SlurmAcct
		fmt.Println("collectors.slurm_acct")
		fmt.Println("1. 通用参数")
		fmt.Println("2. sacct:", c.Sacct)
		fmt.Println("3. since:", c.Since)
		fmt.Println("4. include_states")
		fmt.Println("5. terminal_cache_ttl:", c.TerminalCacheTTL.Duration)
		fmt.Println("6. terminal_cache_path:", c.TerminalCachePath)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.slurm_acct", &c.CollectorConfig)
		case "2":
			c.Sacct = ui.promptDefault("sacct", c.Sacct)
			ui.dirty = true
		case "3":
			c.Since = ui.promptDefault("since", c.Since)
			ui.dirty = true
		case "4":
			ui.editStringList("include_states", &c.IncludeStates)
		case "5":
			c.TerminalCacheTTL.Duration = ui.promptDuration("terminal_cache_ttl", c.TerminalCacheTTL.Duration)
			ui.dirty = true
		case "6":
			c.TerminalCachePath = ui.promptDefault("terminal_cache_path", c.TerminalCachePath)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editIBSwitch() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.IBSwitch
		fmt.Println("collectors.ib_switch_ports")
		fmt.Println("1. 通用参数")
		fmt.Println("2. command:", c.Command)
		fmt.Println("3. local_hca:", c.LocalHCA)
		fmt.Println("4. local_port:", c.LocalPort)
		fmt.Println("5. mapping_file:", c.MappingFile)
		fmt.Println("6. max_concurrency:", c.MaxConcurrency)
		fmt.Println("7. valid_headroom_ratio:", c.ValidHeadroom)
		fmt.Println("8. switches:", len(c.Switches))
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.ib_switch_ports", &c.CollectorConfig)
		case "2":
			c.Command = ui.promptDefault("command", c.Command)
			ui.dirty = true
		case "3":
			c.LocalHCA = ui.promptDefault("local_hca", c.LocalHCA)
			ui.dirty = true
		case "4":
			c.LocalPort = ui.promptDefault("local_port", c.LocalPort)
			ui.dirty = true
		case "5":
			c.MappingFile = ui.promptDefault("mapping_file", c.MappingFile)
			ui.dirty = true
		case "6":
			c.MaxConcurrency = int(ui.promptInt64("max_concurrency", int64(c.MaxConcurrency)))
			ui.dirty = true
		case "7":
			c.ValidHeadroom = ui.promptFloat64("valid_headroom_ratio", c.ValidHeadroom)
			ui.dirty = true
		case "8":
			ui.editIBSwitchTargets()
		case "b":
			return
		}
	}
}

func (ui *UI) editIBSwitchTargets() {
	for {
		ui.clear()
		fmt.Println("collectors.ib_switch_ports.switches")
		for i, sw := range ui.cfg.Collectors.IBSwitch.Switches {
			fmt.Printf("%d. lid=%s ports=%s\n", i+1, sw.LID, sw.Ports)
		}
		fmt.Println("a. 添加")
		fmt.Println("e. 编辑")
		fmt.Println("d. 删除")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "a":
			lid := ui.prompt("lid")
			ports := ui.prompt("ports")
			ui.cfg.Collectors.IBSwitch.Switches = append(ui.cfg.Collectors.IBSwitch.Switches, config.IBSwitchTarget{LID: lid, Ports: ports})
			ui.dirty = true
		case "e":
			idx := ui.promptIndex(len(ui.cfg.Collectors.IBSwitch.Switches))
			if idx >= 0 {
				sw := &ui.cfg.Collectors.IBSwitch.Switches[idx]
				sw.LID = ui.promptDefault("lid", sw.LID)
				sw.Ports = ui.promptDefault("ports", sw.Ports)
				ui.dirty = true
			}
		case "d":
			idx := ui.promptIndex(len(ui.cfg.Collectors.IBSwitch.Switches))
			if idx >= 0 {
				targets := ui.cfg.Collectors.IBSwitch.Switches
				ui.cfg.Collectors.IBSwitch.Switches = append(targets[:idx], targets[idx+1:]...)
				ui.dirty = true
			}
		case "b":
			return
		}
	}
}

func (ui *UI) editGPFSAPI() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.GPFSAPI
		fmt.Println("collectors.gpfs_api")
		fmt.Println("1. 通用参数")
		fmt.Println("2. instances:", len(c.Instances))
		fmt.Println("3. metric_names")
		fmt.Println("4. latency_scale:", c.LatencyScale)
		fmt.Println("5. management")
		fmt.Println("6. quota")
		fmt.Println("7. recovery_groups")
		fmt.Println("8. physical_disks")
		fmt.Println("9. identity_cache")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.gpfs_api", &c.CollectorConfig)
		case "2":
			ui.editGPFSAPIInstances()
		case "3":
			ui.editGPFSAPIMetricNames()
		case "4":
			c.LatencyScale = ui.promptFloat64("latency_scale", c.LatencyScale)
			ui.dirty = true
		case "5":
			ui.editGPFSAPIManagement()
		case "6":
			ui.editGPFSAPIQuota()
		case "7":
			ui.editGPFSAPIRecoveryGroups()
		case "8":
			ui.editGPFSAPIPhysicalDisks()
		case "9":
			ui.editGPFSAPIIdentityCache()
		case "b":
			return
		}
	}
}

func (ui *UI) editGPFSAPIManagement() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.GPFSAPI.Management
		fmt.Println("collectors.gpfs_api.management")
		fmt.Println("1. enabled:", c.Enabled)
		fmt.Println("2. refresh_interval:", c.RefreshInterval.Duration)
		fmt.Println("3. timeout:", c.Timeout.Duration)
		fmt.Println("4. filesystems")
		fmt.Println("5. collect_filesets:", c.CollectFilesets)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			c.Enabled = ui.promptBool("enabled", c.Enabled)
			ui.dirty = true
		case "2":
			c.RefreshInterval.Duration = ui.promptDuration("refresh_interval", c.RefreshInterval.Duration)
			ui.dirty = true
		case "3":
			c.Timeout.Duration = ui.promptDuration("timeout", c.Timeout.Duration)
			ui.dirty = true
		case "4":
			ui.editStringList("filesystems", &c.Filesystems)
		case "5":
			c.CollectFilesets = ui.promptBool("collect_filesets", c.CollectFilesets)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editGPFSAPIQuota() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.GPFSAPI.Quota
		fmt.Println("collectors.gpfs_api.quota")
		fmt.Println("1. enabled:", c.Enabled)
		fmt.Println("2. refresh_interval:", c.RefreshInterval.Duration)
		fmt.Println("3. timeout:", c.Timeout.Duration)
		fmt.Println("4. filesystems")
		fmt.Println("5. filesets")
		fmt.Println("6. include_types")
		fmt.Println("7. block_unit_bytes:", c.BlockUnitBytes)
		fmt.Println("8. max_pages:", c.MaxPages)
		fmt.Println("9. max_entries:", c.MaxEntries)
		fmt.Println("10. emit_zero_limits:", c.EmitZeroLimits)
		fmt.Println("11. emit_zero_usage:", c.EmitZeroUsage)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			c.Enabled = ui.promptBool("enabled", c.Enabled)
			ui.dirty = true
		case "2":
			c.RefreshInterval.Duration = ui.promptDuration("refresh_interval", c.RefreshInterval.Duration)
			ui.dirty = true
		case "3":
			c.Timeout.Duration = ui.promptDuration("timeout", c.Timeout.Duration)
			ui.dirty = true
		case "4":
			ui.editStringList("filesystems", &c.Filesystems)
		case "5":
			ui.editStringList("filesets", &c.Filesets)
		case "6":
			ui.editStringList("include_types", &c.IncludeTypes)
		case "7":
			c.BlockUnitBytes = ui.promptFloat64("block_unit_bytes", c.BlockUnitBytes)
			ui.dirty = true
		case "8":
			c.MaxPages = int(ui.promptInt64("max_pages", int64(c.MaxPages)))
			ui.dirty = true
		case "9":
			c.MaxEntries = int(ui.promptInt64("max_entries", int64(c.MaxEntries)))
			ui.dirty = true
		case "10":
			c.EmitZeroLimits = ui.promptBool("emit_zero_limits", c.EmitZeroLimits)
			ui.dirty = true
		case "11":
			c.EmitZeroUsage = ui.promptBool("emit_zero_usage", c.EmitZeroUsage)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editGPFSAPIRecoveryGroups() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.GPFSAPI.RecoveryGroups
		fmt.Println("collectors.gpfs_api.recovery_groups")
		fmt.Println("1. enabled:", c.Enabled)
		fmt.Println("2. refresh_interval:", c.RefreshInterval.Duration)
		fmt.Println("3. timeout:", c.Timeout.Duration)
		fmt.Println("4. max_groups:", c.MaxGroups)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			c.Enabled = ui.promptBool("enabled", c.Enabled)
			ui.dirty = true
		case "2":
			c.RefreshInterval.Duration = ui.promptDuration("refresh_interval", c.RefreshInterval.Duration)
			ui.dirty = true
		case "3":
			c.Timeout.Duration = ui.promptDuration("timeout", c.Timeout.Duration)
			ui.dirty = true
		case "4":
			c.MaxGroups = int(ui.promptInt64("max_groups", int64(c.MaxGroups)))
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editGPFSAPIPhysicalDisks() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.GPFSAPI.PhysicalDisks
		fmt.Println("collectors.gpfs_api.physical_disks")
		fmt.Println("1. enabled:", c.Enabled)
		fmt.Println("2. refresh_interval:", c.RefreshInterval.Duration)
		fmt.Println("3. timeout:", c.Timeout.Duration)
		fmt.Println("4. max_groups:", c.MaxGroups)
		fmt.Println("5. max_disks:", c.MaxDisks)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			c.Enabled = ui.promptBool("enabled", c.Enabled)
			ui.dirty = true
		case "2":
			c.RefreshInterval.Duration = ui.promptDuration("refresh_interval", c.RefreshInterval.Duration)
			ui.dirty = true
		case "3":
			c.Timeout.Duration = ui.promptDuration("timeout", c.Timeout.Duration)
			ui.dirty = true
		case "4":
			c.MaxGroups = int(ui.promptInt64("max_groups", int64(c.MaxGroups)))
			ui.dirty = true
		case "5":
			c.MaxDisks = int(ui.promptInt64("max_disks", int64(c.MaxDisks)))
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editGPFSAPIIdentityCache() {
	for {
		ui.clear()
		c := &ui.cfg.Collectors.GPFSAPI.IdentityCache
		fmt.Println("collectors.gpfs_api.identity_cache")
		fmt.Println("1. enabled:", c.Enabled)
		fmt.Println("2. command:", c.Command)
		fmt.Println("3. positive_ttl:", c.PositiveTTL.Duration)
		fmt.Println("4. negative_ttl:", c.NegativeTTL.Duration)
		fmt.Println("5. persist_path:", c.PersistPath)
		fmt.Println("6. max_lookups_per_collect:", c.MaxLookupsPerCollect)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			c.Enabled = ui.promptBool("enabled", c.Enabled)
			ui.dirty = true
		case "2":
			c.Command = ui.promptDefault("command", c.Command)
			ui.dirty = true
		case "3":
			c.PositiveTTL.Duration = ui.promptDuration("positive_ttl", c.PositiveTTL.Duration)
			ui.dirty = true
		case "4":
			c.NegativeTTL.Duration = ui.promptDuration("negative_ttl", c.NegativeTTL.Duration)
			ui.dirty = true
		case "5":
			c.PersistPath = ui.promptDefault("persist_path", c.PersistPath)
			ui.dirty = true
		case "6":
			c.MaxLookupsPerCollect = int(ui.promptInt64("max_lookups_per_collect", int64(c.MaxLookupsPerCollect)))
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editGPFSAPIInstances() {
	for {
		ui.clear()
		fmt.Println("collectors.gpfs_api.instances")
		for i, inst := range ui.cfg.Collectors.GPFSAPI.Instances {
			fmt.Printf("%d. name=%s base_url=%s bucket_size=%d username_env=%s password_env=%s insecure=%v\n",
				i+1, inst.Name, inst.BaseURL, inst.BucketSize, inst.UsernameEnv, inst.PasswordEnv, inst.InsecureSkipVerify)
		}
		fmt.Println()
		fmt.Println("a. 添加")
		fmt.Println("e. 编辑")
		fmt.Println("d. 删除")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "a":
			inst := config.GPFSAPIInstanceConfig{
				Name:               ui.prompt("name"),
				BaseURL:            ui.promptDefault("base_url", "https://127.0.0.1:443/scalemgmt/v2/perfmon/data"),
				UsernameEnv:        ui.promptDefault("username_env", "GPFS_API_USER"),
				PasswordEnv:        ui.promptDefault("password_env", "GPFS_API_PASSWORD"),
				BucketSize:         int(ui.promptInt64("bucket_size", 30)),
				InsecureSkipVerify: ui.promptBool("insecure_skip_verify", true),
				NodeKeySeparator:   ui.promptDefault("node_key_separator", "|"),
				NodeKeyIndex:       int(ui.promptInt64("node_key_index", 0)),
			}
			ui.cfg.Collectors.GPFSAPI.Instances = append(ui.cfg.Collectors.GPFSAPI.Instances, inst)
			ui.dirty = true
		case "e":
			idx := ui.promptIndex(len(ui.cfg.Collectors.GPFSAPI.Instances))
			if idx >= 0 {
				ui.editGPFSAPIInstance(idx)
			}
		case "d":
			idx := ui.promptIndex(len(ui.cfg.Collectors.GPFSAPI.Instances))
			if idx >= 0 && ui.confirm("确认删除") {
				instances := ui.cfg.Collectors.GPFSAPI.Instances
				ui.cfg.Collectors.GPFSAPI.Instances = append(instances[:idx], instances[idx+1:]...)
				ui.dirty = true
			}
		case "b":
			return
		}
	}
}

func (ui *UI) editGPFSAPIInstance(idx int) {
	inst := &ui.cfg.Collectors.GPFSAPI.Instances[idx]
	for {
		ui.clear()
		fmt.Println("collectors.gpfs_api.instances[]")
		fmt.Println("1. name:", inst.Name)
		fmt.Println("2. base_url:", inst.BaseURL)
		fmt.Println("3. username:", redact(inst.Username))
		fmt.Println("4. password:", redact(inst.Password))
		fmt.Println("5. username_env:", inst.UsernameEnv)
		fmt.Println("6. password_env:", inst.PasswordEnv)
		fmt.Println("7. bucket_size:", inst.BucketSize)
		fmt.Println("8. insecure_skip_verify:", inst.InsecureSkipVerify)
		fmt.Println("9. node_key_separator:", inst.NodeKeySeparator)
		fmt.Println("10. node_key_index:", inst.NodeKeyIndex)
		fmt.Println("11. headers:", len(inst.Headers))
		fmt.Println("12. query_groups:", len(inst.QueryGroups))
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			inst.Name = ui.promptDefault("name", inst.Name)
			ui.dirty = true
		case "2":
			inst.BaseURL = ui.promptDefault("base_url", inst.BaseURL)
			ui.dirty = true
		case "3":
			inst.Username = ui.promptDefault("username", inst.Username)
			ui.dirty = true
		case "4":
			inst.Password = ui.promptDefault("password", inst.Password)
			ui.dirty = true
		case "5":
			inst.UsernameEnv = ui.promptDefault("username_env", inst.UsernameEnv)
			ui.dirty = true
		case "6":
			inst.PasswordEnv = ui.promptDefault("password_env", inst.PasswordEnv)
			ui.dirty = true
		case "7":
			inst.BucketSize = int(ui.promptInt64("bucket_size", int64(inst.BucketSize)))
			ui.dirty = true
		case "8":
			inst.InsecureSkipVerify = ui.promptBool("insecure_skip_verify", inst.InsecureSkipVerify)
			ui.dirty = true
		case "9":
			inst.NodeKeySeparator = ui.promptDefault("node_key_separator", inst.NodeKeySeparator)
			ui.dirty = true
		case "10":
			inst.NodeKeyIndex = int(ui.promptInt64("node_key_index", int64(inst.NodeKeyIndex)))
			ui.dirty = true
		case "11":
			ui.editStringMap("headers", &inst.Headers)
		case "12":
			ui.editStringGroups("query_groups", &inst.QueryGroups)
		case "b":
			return
		}
	}
}

func (ui *UI) editGPFSAPIMetricNames() {
	names := &ui.cfg.Collectors.GPFSAPI.MetricNames
	for {
		ui.clear()
		fmt.Println("collectors.gpfs_api.metric_names")
		fmt.Println("1. read_ops:", names.ReadOps)
		fmt.Println("2. write_ops:", names.WriteOps)
		fmt.Println("3. bytes_read:", names.BytesRead)
		fmt.Println("4. bytes_written:", names.BytesWritten)
		fmt.Println("5. queue_wait_read:", names.QueueWaitRead)
		fmt.Println("6. queue_wait_write:", names.QueueWaitWrite)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			names.ReadOps = ui.promptDefault("read_ops", names.ReadOps)
			ui.dirty = true
		case "2":
			names.WriteOps = ui.promptDefault("write_ops", names.WriteOps)
			ui.dirty = true
		case "3":
			names.BytesRead = ui.promptDefault("bytes_read", names.BytesRead)
			ui.dirty = true
		case "4":
			names.BytesWritten = ui.promptDefault("bytes_written", names.BytesWritten)
			ui.dirty = true
		case "5":
			names.QueueWaitRead = ui.promptDefault("queue_wait_read", names.QueueWaitRead)
			ui.dirty = true
		case "6":
			names.QueueWaitWrite = ui.promptDefault("queue_wait_write", names.QueueWaitWrite)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editUsers() {
	for {
		ui.clear()
		u := &ui.cfg.Collectors.Users
		fmt.Println("collectors.users")
		fmt.Println("1. 通用参数")
		fmt.Println("2. collect_login_sessions:", u.CollectLoginSessions)
		fmt.Println("3. collect_login_history:", u.CollectLoginHistory)
		fmt.Println("4. login_history_limit:", u.LoginHistoryLimit)
		fmt.Println("5. collect_zombie_processes:", u.CollectZombieProcesses)
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "1":
			ui.editCollector("collectors.users", &u.CollectorConfig)
		case "2":
			u.CollectLoginSessions = ui.promptBool("collect_login_sessions", u.CollectLoginSessions)
			ui.dirty = true
		case "3":
			u.CollectLoginHistory = ui.promptBool("collect_login_history", u.CollectLoginHistory)
			ui.dirty = true
		case "4":
			u.LoginHistoryLimit = int(ui.promptInt64("login_history_limit", int64(u.LoginHistoryLimit)))
			ui.dirty = true
		case "5":
			u.CollectZombieProcesses = ui.promptBool("collect_zombie_processes", u.CollectZombieProcesses)
			ui.dirty = true
		case "b":
			return
		}
	}
}

func (ui *UI) editStringList(name string, values *[]string) {
	for {
		ui.clear()
		fmt.Println(name)
		for i, value := range *values {
			fmt.Printf("%d. %s\n", i+1, value)
		}
		fmt.Println()
		fmt.Println("a. 添加")
		fmt.Println("e. 编辑")
		fmt.Println("d. 删除")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "a":
			value := ui.prompt("新值")
			if value != "" {
				*values = append(*values, value)
				ui.dirty = true
			}
		case "e":
			idx := ui.promptIndex(len(*values))
			if idx >= 0 {
				(*values)[idx] = ui.promptDefault("新值", (*values)[idx])
				ui.dirty = true
			}
		case "d":
			idx := ui.promptIndex(len(*values))
			if idx >= 0 && ui.confirm("确认删除") {
				*values = append((*values)[:idx], (*values)[idx+1:]...)
				ui.dirty = true
			}
		case "b":
			return
		}
	}
}

func (ui *UI) editIntList(name string, values *[]int) {
	for {
		ui.clear()
		fmt.Println(name + " (逗号分隔整数)")
		fmt.Println("当前值:", formatIntList(*values))
		fmt.Println("直接回车保持当前值，输入 !clear 清空")
		raw := ui.promptDefault(name, formatIntList(*values))
		parsed, err := parseCSVInts(raw)
		if err != nil {
			ui.message("无效整数列表: " + err.Error())
			continue
		}
		*values = parsed
		ui.dirty = true
		return
	}
}

func (ui *UI) editStringMap(name string, values *map[string]string) {
	if *values == nil {
		*values = map[string]string{}
	}
	for {
		ui.clear()
		fmt.Println(name)
		keys := sortedMapKeys(*values)
		for i, key := range keys {
			fmt.Printf("%d. %s=%s\n", i+1, key, (*values)[key])
		}
		fmt.Println()
		fmt.Println("a. 添加")
		fmt.Println("e. 编辑")
		fmt.Println("d. 删除")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "a":
			key := ui.prompt("key")
			if key != "" {
				(*values)[key] = ui.prompt("value")
				ui.dirty = true
			}
		case "e":
			idx := ui.promptIndex(len(keys))
			if idx >= 0 {
				key := keys[idx]
				newKey := ui.promptDefault("key", key)
				newValue := ui.promptDefault("value", (*values)[key])
				if newKey != key {
					delete(*values, key)
				}
				(*values)[newKey] = newValue
				ui.dirty = true
			}
		case "d":
			idx := ui.promptIndex(len(keys))
			if idx >= 0 && ui.confirm("确认删除") {
				delete(*values, keys[idx])
				ui.dirty = true
			}
		case "b":
			return
		}
	}
}

func (ui *UI) editStringGroups(name string, groups *[][]string) {
	for {
		ui.clear()
		fmt.Println(name)
		for i, group := range *groups {
			fmt.Printf("%d. %s\n", i+1, strings.Join(group, ", "))
		}
		fmt.Println()
		fmt.Println("a. 添加")
		fmt.Println("e. 编辑")
		fmt.Println("d. 删除")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "a":
			group := parseCSV(ui.prompt("comma-separated values"))
			if len(group) > 0 {
				*groups = append(*groups, group)
				ui.dirty = true
			}
		case "e":
			idx := ui.promptIndex(len(*groups))
			if idx >= 0 {
				(*groups)[idx] = parseCSV(ui.promptDefault("comma-separated values", strings.Join((*groups)[idx], ",")))
				ui.dirty = true
			}
		case "d":
			idx := ui.promptIndex(len(*groups))
			if idx >= 0 && ui.confirm("确认删除") {
				*groups = append((*groups)[:idx], (*groups)[idx+1:]...)
				ui.dirty = true
			}
		case "b":
			return
		}
	}
}

func (ui *UI) editFiles() {
	for {
		ui.clear()
		fmt.Println("collectors.checks.files")
		for i, file := range ui.cfg.Collectors.Checks.Files {
			fmt.Printf("%d. path=%s sha256=%v\n", i+1, file.Path, file.SHA256)
		}
		fmt.Println()
		fmt.Println("a. 添加")
		fmt.Println("e. 编辑")
		fmt.Println("d. 删除")
		fmt.Println("b. 返回")
		switch ui.prompt("选择") {
		case "a":
			path := ui.prompt("path")
			if path != "" {
				sha := ui.promptBool("sha256", false)
				ui.cfg.Collectors.Checks.Files = append(ui.cfg.Collectors.Checks.Files, config.FileCheckConfig{Path: path, SHA256: sha})
				ui.dirty = true
			}
		case "e":
			idx := ui.promptIndex(len(ui.cfg.Collectors.Checks.Files))
			if idx >= 0 {
				file := &ui.cfg.Collectors.Checks.Files[idx]
				file.Path = ui.promptDefault("path", file.Path)
				file.SHA256 = ui.promptBool("sha256", file.SHA256)
				ui.dirty = true
			}
		case "d":
			idx := ui.promptIndex(len(ui.cfg.Collectors.Checks.Files))
			if idx >= 0 && ui.confirm("确认删除") {
				files := ui.cfg.Collectors.Checks.Files
				ui.cfg.Collectors.Checks.Files = append(files[:idx], files[idx+1:]...)
				ui.dirty = true
			}
		case "b":
			return
		}
	}
}

func (ui *UI) printConfig() {
	data, err := config.ToYAML(ui.cfg)
	if err != nil {
		ui.message("打印失败: " + err.Error())
		return
	}
	ui.clear()
	fmt.Print(string(data))
	ui.pause()
}

func (ui *UI) save() error {
	backup, err := config.SaveWithBackup(ui.path, ui.cfg)
	if err != nil {
		return err
	}
	ui.dirty = false
	if backup != "" {
		fmt.Println("备份文件:", backup)
	}
	return nil
}

func (ui *UI) prompt(label string) string {
	fmt.Printf("%s: ", label)
	return ui.readPromptLine()
}

func (ui *UI) promptDefault(label, current string) string {
	fmt.Printf("%s [%s]: ", label, current)
	text := ui.readPromptLine()
	if text == "" {
		return current
	}
	if text == "!clear" {
		return ""
	}
	return text
}

func (ui *UI) readPromptLine() string {
	if !stdinIsTerminal() {
		text, _ := ui.reader.ReadString('\n')
		return cleanInput(text)
	}
	text, err := readRawLine()
	if err != nil {
		text, _ := ui.reader.ReadString('\n')
		return cleanInput(text)
	}
	return cleanInput(text)
}

func stdinIsTerminal() bool {
	info, err := os.Stdin.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

func readRawLine() (string, error) {
	fd := int(os.Stdin.Fd())
	oldState, err := getTermios(fd)
	if err != nil {
		return "", err
	}
	newState := *oldState
	newState.Lflag &^= syscall.ICANON | syscall.ECHO
	newState.Cc[syscall.VMIN] = 1
	newState.Cc[syscall.VTIME] = 0
	if err := setTermios(fd, &newState); err != nil {
		return "", err
	}
	defer func() {
		_ = setTermios(fd, oldState)
	}()

	var buf []byte
	one := make([]byte, 1)
	for {
		n, err := os.Stdin.Read(one)
		if err != nil {
			return "", err
		}
		if n == 0 {
			continue
		}
		b := one[0]
		switch b {
		case '\r', '\n':
			fmt.Println()
			return string(buf), nil
		case '\b', '\x7f':
			buf = eraseLastRune(buf)
		case '\x15':
			for len(buf) > 0 {
				buf = eraseLastRune(buf)
			}
		case '\x03':
			fmt.Println("^C")
			os.Exit(130)
		default:
			if b >= 0x20 || b >= 0x80 {
				buf = append(buf, b)
				_, _ = os.Stdout.Write(one[:1])
			}
		}
	}
}

func eraseLastRune(buf []byte) []byte {
	if len(buf) == 0 {
		return buf
	}
	_, size := utf8.DecodeLastRune(buf)
	if size <= 0 {
		size = 1
	}
	buf = buf[:len(buf)-size]
	_, _ = os.Stdout.Write([]byte("\b \b"))
	return buf
}

func getTermios(fd int) (*syscall.Termios, error) {
	var term syscall.Termios
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), uintptr(syscall.TCGETS), uintptr(unsafe.Pointer(&term)))
	if errno != 0 {
		return nil, errno
	}
	return &term, nil
}

func setTermios(fd int, term *syscall.Termios) error {
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), uintptr(syscall.TCSETS), uintptr(unsafe.Pointer(term)))
	if errno != 0 {
		return errno
	}
	return nil
}

func cleanInput(text string) string {
	text = strings.TrimRight(text, "\r\n")
	out := make([]rune, 0, len(text))
	for _, r := range text {
		switch r {
		case '\b', '\x7f':
			if len(out) > 0 {
				out = out[:len(out)-1]
			}
		case '\x15':
			out = out[:0]
		default:
			out = append(out, r)
		}
	}
	return strings.TrimSpace(string(out))
}

func (ui *UI) promptBool(label string, current bool) bool {
	for {
		def := "n"
		if current {
			def = "y"
		}
		v := strings.ToLower(ui.promptDefault(label+" (y/n)", def))
		switch v {
		case "y", "yes", "true", "1":
			return true
		case "n", "no", "false", "0":
			return false
		}
		fmt.Println("请输入 y 或 n")
	}
}

func (ui *UI) promptDuration(label string, current time.Duration) time.Duration {
	for {
		raw := ui.promptDefault(label, current.String())
		v, err := time.ParseDuration(raw)
		if err == nil {
			return v
		}
		fmt.Println("无效 duration，例如 10s、5m、1h")
	}
}

func (ui *UI) promptInt64(label string, current int64) int64 {
	for {
		raw := ui.promptDefault(label, strconv.FormatInt(current, 10))
		v, err := strconv.ParseInt(raw, 10, 64)
		if err == nil {
			return v
		}
		fmt.Println("无效整数")
	}
}

func (ui *UI) promptFloat64(label string, current float64) float64 {
	for {
		raw := ui.promptDefault(label, strconv.FormatFloat(current, 'f', -1, 64))
		v, err := strconv.ParseFloat(raw, 64)
		if err == nil {
			return v
		}
		fmt.Println("无效数字")
	}
}

func (ui *UI) promptIndex(length int) int {
	if length == 0 {
		ui.message("列表为空")
		return -1
	}
	raw := ui.prompt("编号")
	idx, err := strconv.Atoi(raw)
	if err != nil || idx < 1 || idx > length {
		ui.message("无效编号")
		return -1
	}
	return idx - 1
}

func (ui *UI) confirm(label string) bool {
	return ui.promptBool(label, false)
}

func (ui *UI) message(text string) {
	fmt.Println(text)
	ui.pause()
}

func (ui *UI) pause() {
	fmt.Print("按回车继续...")
	_, _ = ui.reader.ReadString('\n')
}

func (ui *UI) clear() {
	fmt.Print("\033[H\033[2J")
}

func yesNo(v bool) string {
	if v {
		return "有未保存修改"
	}
	return "无"
}

func redact(value string) string {
	if value == "" {
		return ""
	}
	return "***"
}

func sortedMapKeys(values map[string]string) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func sortedStringSliceMapKeys(values map[string][]string) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func parseCSV(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		value := strings.TrimSpace(part)
		if value != "" {
			out = append(out, value)
		}
	}
	return out
}

func parseCSVInts(raw string) ([]int, error) {
	if strings.TrimSpace(raw) == "" {
		return []int{}, nil
	}
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, part := range parts {
		value := strings.TrimSpace(part)
		if value == "" {
			return nil, fmt.Errorf("空值")
		}
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 0 {
			return nil, fmt.Errorf("%q 不是非负整数", value)
		}
		out = append(out, parsed)
	}
	return out, nil
}

func formatIntList(values []int) string {
	parts := make([]string, len(values))
	for i, value := range values {
		parts[i] = strconv.Itoa(value)
	}
	return strings.Join(parts, ", ")
}
