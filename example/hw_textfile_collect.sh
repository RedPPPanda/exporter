root@gnode01:~# cat /usr/local/bin/hw_textfile_collect.sh
#!/usr/bin/env bash

set -u
umask 022

PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
export PATH

TEXTFILE_DIR="/var/lib/node_exporter/textfile_collector"
STATE_DIR="${TEXTFILE_DIR}/state"
LOG_FILE="/var/log/hw_textfile_collect.log"

mkdir -p "${TEXTFILE_DIR}" "${STATE_DIR}" || exit 1
touch "${LOG_FILE}" || exit 1

log() {
  echo "[$(date '+%F %T')] $*" >> "${LOG_FILE}"
}

escape_label() {
  local s="${1:-}"
  s="${s//\\/\\\\}"
  s="${s//\"/\\\"}"
  s="${s//$'\n'/}"
  echo "${s}"
}

collect_edac_memory() {
  local outfile="${TEXTFILE_DIR}/edac_memory.prom"
  local tmpfile
  tmpfile="$(mktemp "${TEXTFILE_DIR}/edac_memory.prom.tmp.XXXXXX")" || return 1

  {
    echo "# HELP edac_memory_ce_count_total Correctable memory errors"
    echo "# TYPE edac_memory_ce_count_total gauge"
    echo "# HELP edac_memory_ce_noinfo_count_total Correctable memory errors without DIMM info"
    echo "# TYPE edac_memory_ce_noinfo_count_total gauge"
    echo "# HELP edac_memory_ue_count_total Uncorrectable memory errors"
    echo "# TYPE edac_memory_ue_count_total gauge"

    local found=0
    local mc_path mc mc_name ce_count ce_noinfo_count ue_count

    shopt -s nullglob
    for mc_path in /sys/devices/system/edac/mc/mc*; do
      [[ -d "${mc_path}" ]] || continue
      mc="$(basename "${mc_path}")"

      mc_name=""
      ce_count=0
      ce_noinfo_count=0
      ue_count=0

      [[ -r "${mc_path}/mc_name" ]] && mc_name="$(<"${mc_path}/mc_name")"
      [[ -r "${mc_path}/ce_count" ]] && ce_count="$(<"${mc_path}/ce_count")"
      [[ -r "${mc_path}/ce_noinfo_count" ]] && ce_noinfo_count="$(<"${mc_path}/ce_noinfo_count")"
      [[ -r "${mc_path}/ue_count" ]] && ue_count="$(<"${mc_path}/ue_count")"

      [[ "${ce_count}" =~ ^[0-9]+$ ]] || ce_count=0
      [[ "${ce_noinfo_count}" =~ ^[0-9]+$ ]] || ce_noinfo_count=0
      [[ "${ue_count}" =~ ^[0-9]+$ ]] || ue_count=0

      found=1

      echo "edac_memory_ce_count_total{mc=\"$(escape_label "${mc}")\",mc_name=\"$(escape_label "${mc_name}")\"} ${ce_count}"
      echo "edac_memory_ce_noinfo_count_total{mc=\"$(escape_label "${mc}")\",mc_name=\"$(escape_label "${mc_name}")\"} ${ce_noinfo_count}"
      echo "edac_memory_ue_count_total{mc=\"$(escape_label "${mc}")\",mc_name=\"$(escape_label "${mc_name}")\"} ${ue_count}"
    done

    echo "# HELP edac_memory_textfile_scrape_success Whether EDAC memory collection succeeded"
    echo "# TYPE edac_memory_textfile_scrape_success gauge"
    echo "edac_memory_textfile_scrape_success 1"
    echo "# HELP edac_memory_controllers_found Whether any memory controllers were found"
    echo "# TYPE edac_memory_controllers_found gauge"
    echo "edac_memory_controllers_found ${found}"
  } > "${tmpfile}" || {
    rm -f "${tmpfile}"
    return 1
  }

  mv -f "${tmpfile}" "${outfile}" || return 1
  chmod 0644 "${outfile}"
}

collect_infiniband_ports() {
  local outfile="${TEXTFILE_DIR}/infiniband_ports.prom"
  local tmpfile
  tmpfile="$(mktemp "${TEXTFILE_DIR}/infiniband_ports.prom.tmp.XXXXXX")" || return 1

  {
    echo "# HELP infiniband_port_state IB port state"
    echo "# TYPE infiniband_port_state gauge"
    echo "# HELP infiniband_port_physical_state IB port physical state"
    echo "# TYPE infiniband_port_physical_state gauge"
    echo "# HELP infiniband_port_link_down_total IB link_downed counter"
    echo "# TYPE infiniband_port_link_down_total gauge"
    echo "# HELP infiniband_port_symbol_error_total IB symbol error counter"
    echo "# TYPE infiniband_port_symbol_error_total gauge"

    local found=0
    local ca_path ca port_path port state phys_state link_down symbol_error
    local ports_base

    shopt -s nullglob
    for ca_path in /sys/class/infiniband/*; do
      [[ -d "${ca_path}" ]] || continue
      ca="$(basename "${ca_path}")"
      ports_base="${ca_path}/ports"
      [[ -d "${ports_base}" ]] || continue

      for port_path in "${ports_base}"/*; do
        [[ -d "${port_path}" ]] || continue
        port="$(basename "${port_path}")"

        state=0
        phys_state=0
        link_down=0
        symbol_error=0

        if [[ -r "${port_path}/state" ]]; then
          state="$(sed -n 's/^\([0-9]\+\):.*/\1/p' "${port_path}/state" 2>/dev/null)"
          [[ -n "${state}" ]] || state="$(awk '{print $1}' "${port_path}/state" 2>/dev/null | tr -d ':')"
        fi
        if [[ -r "${port_path}/phys_state" ]]; then
          phys_state="$(sed -n 's/^\([0-9]\+\):.*/\1/p' "${port_path}/phys_state" 2>/dev/null)"
          [[ -n "${phys_state}" ]] || phys_state="$(awk '{print $1}' "${port_path}/phys_state" 2>/dev/null | tr -d ':')"
        fi
        [[ -r "${port_path}/counters/link_downed" ]] && link_down="$(<"${port_path}/counters/link_downed")"
        [[ -r "${port_path}/counters/symbol_error" ]] && symbol_error="$(<"${port_path}/counters/symbol_error")"

        [[ "${state}" =~ ^[0-9]+$ ]] || state=0
        [[ "${phys_state}" =~ ^[0-9]+$ ]] || phys_state=0
        [[ "${link_down}" =~ ^[0-9]+$ ]] || link_down=0
        [[ "${symbol_error}" =~ ^[0-9]+$ ]] || symbol_error=0

        found=1

        echo "infiniband_port_state{hca=\"$(escape_label "${ca}")\",port=\"$(escape_label "${port}")\"} ${state}"
        echo "infiniband_port_physical_state{hca=\"$(escape_label "${ca}")\",port=\"$(escape_label "${port}")\"} ${phys_state}"
        echo "infiniband_port_link_down_total{hca=\"$(escape_label "${ca}")\",port=\"$(escape_label "${port}")\"} ${link_down}"
        echo "infiniband_port_symbol_error_total{hca=\"$(escape_label "${ca}")\",port=\"$(escape_label "${port}")\"} ${symbol_error}"
      done
    done

    echo "# HELP infiniband_textfile_scrape_success Whether IB collection succeeded"
    echo "# TYPE infiniband_textfile_scrape_success gauge"
    echo "infiniband_textfile_scrape_success 1"
    echo "# HELP infiniband_ports_found Whether any IB ports were found"
    echo "# TYPE infiniband_ports_found gauge"
    echo "infiniband_ports_found ${found}"
  } > "${tmpfile}" || {
    rm -f "${tmpfile}"
    return 1
  }

  mv -f "${tmpfile}" "${outfile}" || return 1
  chmod 0644 "${outfile}"
}

collect_pci_aer_correctable() {
  local outfile="${TEXTFILE_DIR}/pci_aer_correctable.prom"
  local tmpfile
  tmpfile="$(mktemp "${TEXTFILE_DIR}/pci_aer_correctable.prom.tmp.XXXXXX")" || return 1

  local state_file="${STATE_DIR}/pci_aer_correctable.state"
  local new_state_file
  new_state_file="$(mktemp "${STATE_DIR}/pci_aer_correctable.state.tmp.XXXXXX")" || {
    rm -f "${tmpfile}"
    return 1
  }

  declare -A prev_map
  if [[ -r "${state_file}" ]]; then
    while IFS='|' read -r key value; do
      [[ -n "${key}" ]] || continue
      prev_map["${key}"]="${value}"
    done < "${state_file}"
  fi

  {
    echo "# HELP pci_aer_correctable_total PCIe AER correctable error total"
    echo "# TYPE pci_aer_correctable_total counter"
    echo "# HELP pci_aer_correctable_increase Whether PCIe AER correctable error increased since previous run"
    echo "# TYPE pci_aer_correctable_increase gauge"
    echo "# HELP pci_aer_correctable_delta Delta of PCIe AER correctable error since previous run"
    echo "# TYPE pci_aer_correctable_delta gauge"
    echo "# HELP pci_aer_correctable_reset Whether PCIe AER correctable error counter reset since previous run"
    echo "# TYPE pci_aer_correctable_reset gauge"
    echo "# HELP pci_aer_textfile_scrape_success Whether PCIe AER collection succeeded"
    echo "# TYPE pci_aer_textfile_scrape_success gauge"
    echo "# HELP pci_aer_devices_found Whether any PCIe AER devices were found"
    echo "# TYPE pci_aer_devices_found gauge"

    local found=0
    local f dir bdf val key prev increased delta reset

    while IFS= read -r f; do
      [[ -r "${f}" ]] || continue

      dir="$(dirname "${f}")"
      bdf="$(basename "${dir}")"

      val="$(awk '$1=="TOTAL_ERR_COR"{print $2}' "${f}" 2>/dev/null)"
      [[ "${val}" =~ ^[0-9]+$ ]] || val=0

      key="${bdf}"
      prev="${prev_map["${key}"]:-}"

      increased=0
      delta=0
      reset=0

      if [[ -n "${prev}" && "${prev}" =~ ^[0-9]+$ ]]; then
        if (( val > prev )); then
          increased=1
          delta=$(( val - prev ))
        elif (( val < prev )); then
          reset=1
        fi
      fi

      found=1

      echo "pci_aer_correctable_total{bdf=\"$(escape_label "${bdf}")\"} ${val}"
      echo "pci_aer_correctable_increase{bdf=\"$(escape_label "${bdf}")\"} ${increased}"
      echo "pci_aer_correctable_delta{bdf=\"$(escape_label "${bdf}")\"} ${delta}"
      echo "pci_aer_correctable_reset{bdf=\"$(escape_label "${bdf}")\"} ${reset}"

      echo "${key}|${val}" >> "${new_state_file}"

      if (( delta >= 100 )); then
        log "WARN: pci_aer_correctable spike bdf=${bdf} delta=${delta} current=${val}"
      fi
    done < <(find /sys/devices -type f -name 'aer_dev_correctable' 2>/dev/null)

    echo "pci_aer_textfile_scrape_success 1"
    echo "pci_aer_devices_found ${found}"
  } > "${tmpfile}" || {
    rm -f "${tmpfile}" "${new_state_file}"
    return 1
  }

  mv -f "${tmpfile}" "${outfile}" || {
    rm -f "${new_state_file}"
    return 1
  }
  chmod 0644 "${outfile}"

  mv -f "${new_state_file}" "${state_file}" || return 1
  chmod 0644 "${state_file}"
}

collect_netdev_statistics() {
  local outfile="${TEXTFILE_DIR}/netdev_statistics.prom"
  local tmpfile
  tmpfile="$(mktemp "${TEXTFILE_DIR}/netdev_statistics.prom.tmp.XXXXXX")" || return 1

  local state_file="${STATE_DIR}/netdev_statistics.state"
  local new_state_file
  new_state_file="$(mktemp "${STATE_DIR}/netdev_statistics.state.tmp.XXXXXX")" || {
    rm -f "${tmpfile}"
    return 1
  }

  local EXCLUDE_IFACE_REGEX='^(lo|docker.*|veth.*|cni.*|flannel.*|kube-ipvs0|kube.*|br-.*|virbr.*|tap.*|tun.*|wg.*)$'

  get_driver() {
    local iface="$1"
    local uevent="/sys/class/net/${iface}/device/uevent"
    local drv=""
    if [[ -r "${uevent}" ]]; then
      drv="$(awk -F= '$1=="DRIVER"{print $2}' "${uevent}" 2>/dev/null)"
    fi
    echo "${drv}"
  }

  get_bdf() {
    local iface="$1"
    local devpath=""
    if [[ -e "/sys/class/net/${iface}/device" ]]; then
      devpath="$(readlink -f "/sys/class/net/${iface}/device" 2>/dev/null || true)"
      [[ -n "${devpath}" ]] && basename "${devpath}"
    fi
  }

  declare -A prev_map
  if [[ -r "${state_file}" ]]; then
    while IFS='|' read -r key value; do
      [[ -n "${key}" ]] || continue
      prev_map["${key}"]="${value}"
    done < "${state_file}"
  fi

  {
    echo "# HELP netdev_stat_total Network device statistic total"
    echo "# TYPE netdev_stat_total gauge"
    echo "# HELP netdev_stat_increase Whether network device statistic increased since previous run"
    echo "# TYPE netdev_stat_increase gauge"
    echo "# HELP netdev_stat_delta Delta of network device statistic since previous run"
    echo "# TYPE netdev_stat_delta gauge"
    echo "# HELP netdev_stat_reset Whether network device statistic reset since previous run"
    echo "# TYPE netdev_stat_reset gauge"

    local found=0
    local iface iface_path stats_dir
    local ifindex mac operstate carrier driver bdf
    local f fp v key prev increased delta reset
    local iface_l ifindex_l mac_l operstate_l carrier_l driver_l bdf_l

    shopt -s nullglob
    for iface_path in /sys/class/net/*; do
      [[ -e "${iface_path}" ]] || continue
      iface="$(basename "${iface_path}")"

      [[ "${iface}" =~ ${EXCLUDE_IFACE_REGEX} ]] && continue

      stats_dir="${iface_path}/statistics"
      [[ -d "${stats_dir}" ]] || continue

      ifindex=""
      mac=""
      operstate=""
      carrier=""
      driver=""
      bdf=""

      [[ -r "${iface_path}/ifindex" ]] && ifindex="$(<"${iface_path}/ifindex")"
      [[ -r "${iface_path}/address" ]] && mac="$(<"${iface_path}/address")"
      [[ -r "${iface_path}/operstate" ]] && operstate="$(<"${iface_path}/operstate")"
      [[ -r "${iface_path}/carrier" ]] && carrier="$(<"${iface_path}/carrier")"
      driver="$(get_driver "${iface}")"
      bdf="$(get_bdf "${iface}")"

      iface_l="$(escape_label "${iface}")"
      ifindex_l="$(escape_label "${ifindex}")"
      mac_l="$(escape_label "${mac}")"
      operstate_l="$(escape_label "${operstate}")"
      carrier_l="$(escape_label "${carrier}")"
      driver_l="$(escape_label "${driver}")"
      bdf_l="$(escape_label "${bdf}")"

      for fp in "${stats_dir}"/*; do
        [[ -f "${fp}" ]] || continue
        f="$(basename "${fp}")"
        v="$(<"${fp}")"
        [[ "${v}" =~ ^[0-9]+$ ]] || continue

        found=1

        key="${iface}|${f}"
        prev="${prev_map["${key}"]:-}"

        increased=0
        delta=0
        reset=0

        if [[ -n "${prev}" && "${prev}" =~ ^[0-9]+$ ]]; then
          if (( v > prev )); then
            increased=1
            delta=$(( v - prev ))
          elif (( v < prev )); then
            reset=1
          fi
        fi

        echo "netdev_stat_total{iface=\"${iface_l}\",ifindex=\"${ifindex_l}\",mac=\"${mac_l}\",bdf=\"${bdf_l}\",driver=\"${driver_l}\",operstate=\"${operstate_l}\",carrier=\"${carrier_l}\",stat=\"${f}\"} ${v}"
        echo "netdev_stat_increase{iface=\"${iface_l}\",ifindex=\"${ifindex_l}\",mac=\"${mac_l}\",bdf=\"${bdf_l}\",driver=\"${driver_l}\",operstate=\"${operstate_l}\",carrier=\"${carrier_l}\",stat=\"${f}\"} ${increased}"
        echo "netdev_stat_delta{iface=\"${iface_l}\",ifindex=\"${ifindex_l}\",mac=\"${mac_l}\",bdf=\"${bdf_l}\",driver=\"${driver_l}\",operstate=\"${operstate_l}\",carrier=\"${carrier_l}\",stat=\"${f}\"} ${delta}"
        echo "netdev_stat_reset{iface=\"${iface_l}\",ifindex=\"${ifindex_l}\",mac=\"${mac_l}\",bdf=\"${bdf_l}\",driver=\"${driver_l}\",operstate=\"${operstate_l}\",carrier=\"${carrier_l}\",stat=\"${f}\"} ${reset}"

        echo "${key}|${v}" >> "${new_state_file}"
      done
    done

    echo "# HELP netdev_textfile_scrape_success Whether netdev textfile collection succeeded"
    echo "# TYPE netdev_textfile_scrape_success gauge"
    echo "netdev_textfile_scrape_success 1"
    echo "# HELP netdev_textfile_interfaces_found Whether any netdev interface/statistics were found"
    echo "# TYPE netdev_textfile_interfaces_found gauge"
    echo "netdev_textfile_interfaces_found ${found}"
  } > "${tmpfile}" || {
    rm -f "${tmpfile}" "${new_state_file}"
    return 1
  }

  mv -f "${tmpfile}" "${outfile}" || {
    rm -f "${new_state_file}"
    return 1
  }
  chmod 0644 "${outfile}"

  mv -f "${new_state_file}" "${state_file}" || return 1
  chmod 0644 "${state_file}"
}

run_collector() {
  local name="$1"
  local func="$2"

  if "${func}"; then
    log "INFO: ${name} success"
  else
    log "ERROR: ${name} failed"
  fi
}

run_collector "edac_memory" collect_edac_memory
run_collector "infiniband_ports" collect_infiniband_ports
run_collector "pci_aer_correctable" collect_pci_aer_correctable
run_collector "netdev_statistics" collect_netdev_statistics
