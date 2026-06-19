#!/usr/bin/env python3
import argparse
import os
import time
import json
import urllib.parse
import requests
from collections import defaultdict

DEFAULT_URL = "https://192.168.25.246:443/scalemgmt/v2/perfmon/data"


def fetch_metrics(base_url, user, password, metrics, bucket_size, timeout, verify):
    query = f"metrics {','.join(metrics)} last 1 bucket_size {bucket_size}"
    url = f"{base_url}?query={urllib.parse.quote(query)}"

    resp = requests.get(
        url,
        auth=(user, password),
        headers={"Accept": "application/json"},
        timeout=timeout,
        verify=verify,
    )
    resp.raise_for_status()
    return resp.json()


def extract_cluster_sum(pd, metric_name):
    total = 0
    for i in range(len(pd["legend"])):
        if pd["legend"][i]["caption"] == metric_name:
            val = pd["rows"][0]["values"][i]
            if val is not None:
                total += val
    return total


def extract_node_group(pd, metric_names):
    result = defaultdict(lambda: defaultdict(float))

    for i in range(len(pd["legend"])):
        key = pd["legend"][i]["keys"][0]
        parts = key.split("|")
        node = parts[0]
        metric = pd["legend"][i]["caption"]
        val = pd["rows"][0]["values"][i]

        if val is None:
            val = 0

        if metric in metric_names:
            result[node][metric] += val

    return result


def safe_div(a, b):
    return a / b if b != 0 else 0


def write_prometheus(path, lines):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write("\n".join(lines) + "\n")
    os.replace(tmp, path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=DEFAULT_URL)
    parser.add_argument("--user", default=os.getenv("GPFS_API_USER"))
    parser.add_argument("--password", default=os.getenv("GPFS_API_PASSWORD"))
    parser.add_argument("--bucket-size", type=int, default=30)
    parser.add_argument("--timeout", type=int, default=20)
    parser.add_argument("--output", required=True)
    parser.add_argument("--insecure", action="store_true")

    args = parser.parse_args()

    if not args.user or not args.password:
        raise SystemExit("missing credentials")

    verify = not args.insecure

    # === 查询 ===
    pd_ops = fetch_metrics(
        args.base_url,
        args.user,
        args.password,
        ["gpfs_nsdds_read_ops", "gpfs_nsdds_write_ops"],
        args.bucket_size,
        args.timeout,
        verify,
    )["performanceData"]

    pd_bytes = fetch_metrics(
        args.base_url,
        args.user,
        args.password,
        ["gpfs_nsdds_bytes_read", "gpfs_nsdds_bytes_written"],
        args.bucket_size,
        args.timeout,
        verify,
    )["performanceData"]

    pd_lat_rd = fetch_metrics(
        args.base_url,
        args.user,
        args.password,
        ["gpfs_nsdds_tot_queue_wait_rd", "gpfs_nsdds_read_ops"],
        args.bucket_size,
        args.timeout,
        verify,
    )["performanceData"]

    pd_lat_wr = fetch_metrics(
        args.base_url,
        args.user,
        args.password,
        ["gpfs_nsdds_tot_queue_wait_wr", "gpfs_nsdds_write_ops"],
        args.bucket_size,
        args.timeout,
        verify,
    )["performanceData"]

    ts = pd_ops["rows"][0]["tstamp"]

    # === cluster ===
    read_sum = extract_cluster_sum(pd_ops, "gpfs_nsdds_read_ops")
    write_sum = extract_cluster_sum(pd_ops, "gpfs_nsdds_write_ops")

    read_iops = read_sum / args.bucket_size
    write_iops = write_sum / args.bucket_size

    read_bytes = extract_cluster_sum(pd_bytes, "gpfs_nsdds_bytes_read")
    write_bytes = extract_cluster_sum(pd_bytes, "gpfs_nsdds_bytes_written")

    read_bps = read_bytes / args.bucket_size
    write_bps = write_bytes / args.bucket_size

    total_wait_rd = extract_cluster_sum(pd_lat_rd, "gpfs_nsdds_tot_queue_wait_rd")
    total_ops_rd = extract_cluster_sum(pd_lat_rd, "gpfs_nsdds_read_ops")

    total_wait_wr = extract_cluster_sum(pd_lat_wr, "gpfs_nsdds_tot_queue_wait_wr")
    total_ops_wr = extract_cluster_sum(pd_lat_wr, "gpfs_nsdds_write_ops")

    read_latency = safe_div(total_wait_rd, total_ops_rd)
    write_latency = safe_div(total_wait_wr, total_ops_wr)

    # === node ===
    node_ops = extract_node_group(
        pd_ops,
        ["gpfs_nsdds_read_ops", "gpfs_nsdds_write_ops"],
    )

    node_bytes = extract_node_group(
        pd_bytes,
        ["gpfs_nsdds_bytes_read", "gpfs_nsdds_bytes_written"],
    )

    node_lat_rd = extract_node_group(
        pd_lat_rd,
        ["gpfs_nsdds_tot_queue_wait_rd", "gpfs_nsdds_read_ops"],
    )

    node_lat_wr = extract_node_group(
        pd_lat_wr,
        ["gpfs_nsdds_tot_queue_wait_wr", "gpfs_nsdds_write_ops"],
    )

    lines = []

    # === cluster metrics ===
    lines.append(f"gpfs_api_cluster_read_iops {read_iops}")
    lines.append(f"gpfs_api_cluster_write_iops {write_iops}")
    lines.append(f"gpfs_api_cluster_overall_iops {read_iops + write_iops}")

    lines.append(f"gpfs_api_cluster_read_bps {read_bps}")
    lines.append(f"gpfs_api_cluster_write_bps {write_bps}")
    lines.append(f"gpfs_api_cluster_overall_bps {read_bps + write_bps}")

    lines.append(f"gpfs_api_cluster_read_latency_seconds {read_latency}")
    lines.append(f"gpfs_api_cluster_write_latency_seconds {write_latency}")

    # === node metrics ===
    for node in node_ops:
        ro = node_ops[node]["gpfs_nsdds_read_ops"]
        wo = node_ops[node]["gpfs_nsdds_write_ops"]

        rb = node_bytes[node]["gpfs_nsdds_bytes_read"]
        wb = node_bytes[node]["gpfs_nsdds_bytes_written"]

        rd_wait = node_lat_rd[node]["gpfs_nsdds_tot_queue_wait_rd"]
        rd_ops = node_lat_rd[node]["gpfs_nsdds_read_ops"]

        wr_wait = node_lat_wr[node]["gpfs_nsdds_tot_queue_wait_wr"]
        wr_ops = node_lat_wr[node]["gpfs_nsdds_write_ops"]

        lines.append(f'gpfs_api_node_read_iops{{node="{node}"}} {ro / args.bucket_size}')
        lines.append(f'gpfs_api_node_write_iops{{node="{node}"}} {wo / args.bucket_size}')
        lines.append(f'gpfs_api_node_overall_iops{{node="{node}"}} {(ro + wo) / args.bucket_size}')

        lines.append(f'gpfs_api_node_read_bps{{node="{node}"}} {rb / args.bucket_size}')
        lines.append(f'gpfs_api_node_write_bps{{node="{node}"}} {wb / args.bucket_size}')
        lines.append(f'gpfs_api_node_overall_bps{{node="{node}"}} {(rb + wb) / args.bucket_size}')

        lines.append(
            f'gpfs_api_node_read_latency_seconds{{node="{node}"}} {safe_div(rd_wait, rd_ops)}'
        )
        lines.append(
            f'gpfs_api_node_write_latency_seconds{{node="{node}"}} {safe_div(wr_wait, wr_ops)}'
        )

    # === meta ===
    lines.append(f"gpfs_api_bucket_size_seconds {args.bucket_size}")
    lines.append(f"gpfs_api_bucket_end_timestamp_seconds {ts}")
    lines.append(f"gpfs_api_scrape_timestamp_seconds {int(time.time())}")

    write_prometheus(args.output, lines)


if __name__ == "__main__":
    main()
