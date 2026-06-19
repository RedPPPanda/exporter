#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="/var/lib/node_exporter/textfile_collector"
OUT_FILE="${OUT_DIR}/infiniband_errors.prom"
TMP_FILE="$(mktemp "${OUT_DIR}/infiniband_errors.prom.tmp.XXXXXX")"

cleanup() {
    rm -f "$TMP_FILE"
}
trap cleanup EXIT

mkdir -p "$OUT_DIR"

echo '# HELP infiniband_port_rcv_errors_total IB receive errors' >> "$TMP_FILE"
echo '# TYPE infiniband_port_rcv_errors_total counter' >> "$TMP_FILE"
echo '# HELP infiniband_textfile_scrape_success IB scrape success' >> "$TMP_FILE"
echo '# TYPE infiniband_textfile_scrape_success gauge' >> "$TMP_FILE"

FOUND=0

for DEV in /sys/class/infiniband/*; do
    HCA=$(basename "$DEV")

    for PORT in "$DEV"/ports/*; do
        PORT_NUM=$(basename "$PORT")

        FILE="$PORT/counters/port_rcv_errors"

        if [[ -f "$FILE" ]]; then
            VALUE=$(cat "$FILE" 2>/dev/null || echo 0)

            echo "infiniband_port_rcv_errors_total{hca=\"$HCA\",port=\"$PORT_NUM\"} $VALUE" >> "$TMP_FILE"
            FOUND=1
        fi
    done
done

if [[ "$FOUND" -eq 1 ]]; then
    echo "infiniband_textfile_scrape_success 1" >> "$TMP_FILE"
else
    echo "infiniband_textfile_scrape_success 0" >> "$TMP_FILE"
fi

mv "$TMP_FILE" "$OUT_FILE"

