#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import csv
import re
import subprocess
import threading
import time
from datetime import datetime
import requests


# ==============================================
# ✏️  CONFIGURACIÓN
# ==============================================

QUERY_NAME              = "Q19_Product_Type_Profit"
OUTPUT_CSV              = "hive_q19_resumen_energia.csv"
HIVE_DATABASE           = "tpch_indices_compresion"

ITERATIONS              = 10
START_ITERATION         = 1       # ← arranca desde aquí
SAMPLE_INTERVAL_SECONDS = 2
QUERY_TIMEOUT_SECONDS   = 4 * 60 * 60
COLD_START_EACH_ITER    = True

# Parámetros específicos de la Q19
BRAND1 = "Brand#12"
BRAND2 = "Brand#23"
BRAND3 = "Brand#34"
Q1     = 1
Q2     = 10
Q3     = 20


# ==============================================
# ✏️  QUERY SQL — CAMBIA AQUÍ LA CONSULTA
# ==============================================

def build_query():
    return f"""
USE {HIVE_DATABASE};

SELECT
    SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue
FROM
    lineitem l
    JOIN part p ON l.l_partkey = p.p_partkey
WHERE
    l.l_shipmode     IN ('AIR', 'AIR REG')
    AND l.l_shipinstruct = 'DELIVER IN PERSON'
    AND (
        (
            p.p_brand     = '{BRAND1}'
            AND p.p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
            AND l.l_quantity  >= {Q1}
            AND l.l_quantity  <= {Q1} + 10
            AND p.p_size BETWEEN 1 AND 5
        )
        OR
        (
            p.p_brand     = '{BRAND2}'
            AND p.p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
            AND l.l_quantity  >= {Q2}
            AND l.l_quantity  <= {Q2} + 10
            AND p.p_size BETWEEN 1 AND 10
        )
        OR
        (
            p.p_brand     = '{BRAND3}'
            AND p.p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
            AND l.l_quantity  >= {Q3}
            AND l.l_quantity  <= {Q3} + 10
            AND p.p_size BETWEEN 1 AND 15
        )
    );
""".strip()

# ==============================================
# CONFIG CLUSTER
# ==============================================

NODES = {
    "node1": "10.150.45.230",
    "node2": "10.150.45.231",
    "node3": "10.150.45.232",
}

SSH_USER = "hadoop"

ENDPOINTS = {
    "node1": "http://10.150.45.230:8080/metrics",
    "node2": "http://10.150.45.231:8080/metrics",
    "node3": "http://10.150.45.232:8080/metrics",
}

YARN_RM_API     = "http://10.150.45.232:8088/ws/v1/cluster"
JOB_HISTORY_API = "http://10.150.45.232:19888/ws/v1/history/mapreduce"

HADOOP_HOME = "/opt/hadoop"
HIVE_HOME   = "/opt/hive"

HOSTNAME_TO_NODE = {
    "master":        "node3",
    "worker1":       "node2",
    "worker2":       "node1",
    "10.150.45.232": "node3",
    "10.150.45.231": "node2",
    "10.150.45.230": "node1",
}

# 33 columnas exactas — sin duplicados ni typos
FIELDNAMES = [
    "query", "iteration", "row_type", "timestamp_iso",
    "power_node1_watts",
    "power_node2_watts",
    "power_node3_watts",
    "power_total_watts",
    "elapsed_seconds",
    "job_wall_s",
    "hive_time_taken_s",
    "shuffle_wall_s",
    "MAP_cpu_node1_s",
    "MAP_cpu_node2_s",
    "MAP_cpu_node3_s",
    "MAP_wall_node1_s",
    "MAP_wall_node2_s",
    "MAP_wall_node3_s",
    "REDUCE_cpu_node1_s",
    "REDUCE_cpu_node2_s",
    "REDUCE_cpu_node3_s",
    "REDUCE_wall_node1_s",
    "REDUCE_wall_node2_s",
    "REDUCE_wall_node3_s",
    "SCHED_DELAY_node1_s",
    "SCHED_DELAY_node2_s",
    "SCHED_DELAY_node3_s",
    "MAP_OVERHEAD_node1_s",
    "MAP_OVERHEAD_node2_s",
    "MAP_OVERHEAD_node3_s",
    "REDUCE_OVERHEAD_node1_s",
    "REDUCE_OVERHEAD_node2_s",
    "REDUCE_OVERHEAD_node3_s",
]

EMPTY_COLS = {k: "" for k in FIELDNAMES[9:]}


# ==============================================
# SSH helpers
# ==============================================

def run_ssh(host, cmd, timeout=60):
    r = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no",
         f"{SSH_USER}@{host}", f"source ~/.bashrc 2>/dev/null; {cmd}"],
        text=True, capture_output=True, timeout=timeout,
    )
    if r.returncode != 0:
        raise RuntimeError(f"[SSH {host}] fallo:\n{r.stderr}")
    return r.stdout.strip()

def try_ssh(host, cmd, timeout=60):
    try:
        return True, run_ssh(host, cmd, timeout=timeout)
    except Exception as e:
        return False, str(e)


# ==============================================
# Scaphandre helpers
# ==============================================

def fetch_metrics_text(url):
    r = requests.get(url, timeout=5)
    r.raise_for_status()
    return r.text

def sum_java_power_microwatts(text):
    total = 0.0
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        if "scaph_process_power_consumption_microwatts" not in line:
            continue
        if "java" not in line.lower():
            continue
        try:
            total += float(line.split()[-1])
        except Exception:
            pass
    return total

def get_power_watts(endpoint):
    return sum_java_power_microwatts(fetch_metrics_text(endpoint)) / 1_000_000.0

def sanity_check_scaphandre():
    print("Verificando Scaphandre en los 3 nodos...")
    for node, endpoint in ENDPOINTS.items():
        txt = fetch_metrics_text(endpoint)
        if not any(
            "scaph_process_power_consumption_microwatts" in l and "java" in l.lower()
            for l in txt.splitlines() if not l.startswith("#")
        ):
            raise RuntimeError(f"{node}: No detecta procesos Java en {endpoint}")
        w = sum_java_power_microwatts(txt) / 1_000_000.0
        print(f"  {node}: OK | {w:.6f} W")


# ==============================================
# Cold start
# ==============================================

def cold_start_hadoop_cluster():
    print("Cold start: deteniendo cluster...")
    master = NODES["node3"]
    try:
        run_ssh(master, f"{HADOOP_HOME}/sbin/stop-all.sh", timeout=180)
        print("  Hadoop detenido")
    except Exception as e:
        print(f"  Error al detener: {e}")
    time.sleep(8)
    print("  Limpiando cache del SO en los 3 nodos...")
    for node, host in NODES.items():
        run_ssh(host, "sudo /usr/local/bin/clear_cache.sh", timeout=30)
    time.sleep(3)
    print("  Iniciando cluster...")
    run_ssh(master, f"{HADOOP_HOME}/sbin/start-all.sh", timeout=180)
    print("  Esperando safemode...")
    time.sleep(15)
    run_ssh(master, f"{HADOOP_HOME}/bin/hdfs dfsadmin -safemode wait", timeout=300)
    time.sleep(10)
    try:
        requests.get(f"{YARN_RM_API}/info", timeout=5).raise_for_status()
        print("  Cluster listo")
    except Exception as e:
        print(f"  YARN RM no responde: {e}")


# ==============================================
# Ejecutar Hive
# ==============================================

def execute_hive_query_remote(sql, comment, timeout_s):
    master   = NODES["node3"]
    tmp_file = f"/tmp/hive_query_{int(time.time())}.hql"
    escaped  = f"-- {comment}\n{sql}".replace("'", "'\\''")
    run_ssh(master, f"echo '{escaped}' > {tmp_file}", timeout=10)
    cmd = f"""
export HADOOP_HOME={HADOOP_HOME}
export HIVE_HOME={HIVE_HOME}
export HADOOP_PREFIX={HADOOP_HOME}
export PATH={HADOOP_HOME}/bin:{HIVE_HOME}/bin:$PATH
export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java))))
{HIVE_HOME}/bin/hive -f {tmp_file} 2>&1
"""
    start = time.time()
    try:
        result = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", f"{SSH_USER}@{master}", cmd],
            text=True, capture_output=True, timeout=timeout_s,
        )
        elapsed = time.time() - start
        try_ssh(master, f"rm -f {tmp_file}", timeout=5)
        return result.returncode == 0, elapsed, result.stdout + "\n" + result.stderr
    except subprocess.TimeoutExpired:
        elapsed = time.time() - start
        try_ssh(master, f"rm -f {tmp_file}", timeout=5)
        return False, elapsed, f"TIMEOUT after {timeout_s}s"
    except Exception as e:
        elapsed = time.time() - start
        try_ssh(master, f"rm -f {tmp_file}", timeout=5)
        return False, elapsed, str(e)

def extract_yarn_app_id(output):
    matches = re.findall(r"application_\d+_\d+", output)
    return matches[-1] if matches else None

def extract_hive_time_taken(output):
    matches = re.findall(r"Time taken: ([\d.]+) seconds", output)
    return float(matches[-1]) if matches else None


# ==============================================
# Attempts del job
# ==============================================

def get_attempts(job_id):
    tasks = requests.get(
        f"{JOB_HISTORY_API}/jobs/{job_id}/tasks", timeout=10
    ).json().get("tasks", {}).get("task", [])

    all_attempts = []
    for task in tasks:
        atts = requests.get(
            f"{JOB_HISTORY_API}/jobs/{job_id}/tasks/{task['id']}/attempts",
            timeout=10
        ).json().get("taskAttempts", {}).get("taskAttempt", [])

        for a in atts:
            s = a.get("startTime", 0)
            f = a.get("finishTime", 0)
            if s <= 0:
                continue
            hostname = a.get("nodeHttpAddress", "").split(":")[0]
            all_attempts.append({
                "type":        task["type"],
                "state":       a["state"],
                "node":        HOSTNAME_TO_NODE.get(hostname, hostname),
                "start_ms":    s,
                "finish_ms":   f,
                "duration_ms": f - s if f > s else 0,
            })
    return all_attempts


# ==============================================
# Analizar fases
# ==============================================

def analyze_phases(job_id, attempts):
    succeeded = [a for a in attempts if a["state"] == "SUCCEEDED"]
    map_att   = [a for a in succeeded if a["type"] == "MAP"]
    red_att   = [a for a in succeeded if a["type"] == "REDUCE"]
    nodes     = ["node1", "node2", "node3"]

    def aggr(att_list):
        res = {n: {"cpu_ms": 0, "intervals": []} for n in nodes}
        for a in att_list:
            n = a["node"]
            if n not in res:
                continue
            res[n]["cpu_ms"] += a["duration_ms"]
            if a["duration_ms"] > 0:
                res[n]["intervals"].append((a["start_ms"], a["finish_ms"]))
        for n, d in res.items():
            ivs = d["intervals"]
            d["wall_ms"] = (
                max(i[1] for i in ivs) - min(i[0] for i in ivs)
            ) if ivs else 0
        return res

    map_by_node = aggr(map_att)
    red_by_node = aggr(red_att)

    starts           = [a["start_ms"]  for a in succeeded]
    finishes         = [a["finish_ms"] for a in succeeded]
    job_wall_ms      = (max(finishes) - min(starts)) if starts else 0
    job_start_global = min(starts) if starts else 0

    shuffle_ms = 0
    if map_att and red_att:
        max_map = max(a["finish_ms"] for a in map_att)
        min_red = min(a["start_ms"]  for a in red_att)
        if min_red > max_map:
            shuffle_ms = min_red - max_map

    sched_delay = {}
    map_ovh     = {}
    red_ovh     = {}
    for n in nodes:
        nt = [a for a in succeeded if a["node"] == n]
        sched_delay[n] = (
            max(0, min(a["start_ms"] for a in nt) - job_start_global)
            if nt else 0
        )
        map_ovh[n] = max(0, map_by_node[n]["wall_ms"] - map_by_node[n]["cpu_ms"])
        red_ovh[n] = max(0, red_by_node[n]["wall_ms"] - red_by_node[n]["cpu_ms"])

    return {
        "job_id":       job_id,
        "job_wall_ms":  job_wall_ms,
        "map_by_node":  map_by_node,
        "red_by_node":  red_by_node,
        "shuffle_ms":   shuffle_ms,
        "n_map":        len(map_att),
        "n_red":        len(red_att),
        "sched_delay":  sched_delay,
        "map_ovh":      map_ovh,
        "red_ovh":      red_ovh,
    }


# ==============================================
# Mostrar resumen en consola
# ==============================================

def print_phases(ph, iteration, hive_time):
    nodes = ["node1", "node2", "node3"]
    W = 120
    print("\n" + "=" * W)
    print(f"  ITERACION {iteration} | JOB: {ph['job_id']}")
    print("=" * W)
    ht = f"{hive_time:.3f} s" if hive_time else "N/A"
    print(f"  job_wall_s      = {ph['job_wall_ms']/1000:.3f} s")
    print(f"  hive_time_taken = {ht}")
    print(f"  shuffle_wall_s  = {ph['shuffle_ms']/1000:.3f} s")
    print(f"  tasks MAP: {ph['n_map']}  tasks REDUCE: {ph['n_red']}")
    print("─" * W)
    print(f"  {'NODO':<8} {'MAP_cpu_s':>11} {'MAP_wall_s':>11} {'MAP_ovh_s':>11} {'SCHED_s':>10} {'RED_cpu_s':>11} {'RED_wall_s':>11} {'RED_ovh_s':>11}")
    print("─" * W)
    for n in nodes:
        print(
            f"  {n:<8}"
            f" {ph['map_by_node'][n]['cpu_ms']/1000:>11.3f}"
            f" {ph['map_by_node'][n]['wall_ms']/1000:>11.3f}"
            f" {ph['map_ovh'][n]/1000:>11.3f}"
            f" {ph['sched_delay'][n]/1000:>10.3f}"
            f" {ph['red_by_node'][n]['cpu_ms']/1000:>11.3f}"
            f" {ph['red_by_node'][n]['wall_ms']/1000:>11.3f}"
            f" {ph['red_ovh'][n]/1000:>11.3f}"
        )
    print("=" * W)


# ==============================================
# Sampling thread Scaphandre
# ==============================================

_sampling = False

def sampler_loop(iteration, start_ts, writer, fh):
    global _sampling
    while _sampling:
        elapsed = time.time() - start_ts
        try:
            p1 = get_power_watts(ENDPOINTS["node1"])
            p2 = get_power_watts(ENDPOINTS["node2"])
            p3 = get_power_watts(ENDPOINTS["node3"])
        except Exception as e:
            print(f"  Error sampling: {e}")
            time.sleep(SAMPLE_INTERVAL_SECONDS)
            continue
        row = {
            "query":             QUERY_NAME,
            "iteration":         iteration,
            "row_type":          "sample",
            "timestamp_iso":     datetime.now().isoformat(),
            "power_node1_watts": f"{p1:.6f}",
            "power_node2_watts": f"{p2:.6f}",
            "power_node3_watts": f"{p3:.6f}",
            "power_total_watts": f"{p1+p2+p3:.6f}",
            "elapsed_seconds":   f"{elapsed:.3f}",
        }
        row.update(EMPTY_COLS)
        writer.writerow(row)
        fh.flush()
        time.sleep(SAMPLE_INTERVAL_SECONDS)


# ==============================================
# MAIN
# ==============================================

def main():
    global _sampling

    print("=" * 70)
    print(f"TPC-H Hive — {QUERY_NAME}")
    print(f"Database   : {HIVE_DATABASE}")
    print(f"Cluster    : Master={NODES['node3']} | Workers={NODES['node1']},{NODES['node2']}")
    print(f"Iteraciones: {ITERATIONS} | Sampling: {SAMPLE_INTERVAL_SECONDS}s | Cold start: {COLD_START_EACH_ITER}")
    print(f"Output     : {OUTPUT_CSV}")
    print("=" * 70)

    sanity_check_scaphandre()
    hive_query = build_query()
    print(f"\nQuery SQL:\n{hive_query}\n")

    def ms(val):
        return round(val / 1000, 3) if val else ""

    with open(OUTPUT_CSV, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDNAMES)
        writer.writeheader()
        fh.flush()

        try:
            for it in range(1, ITERATIONS + 1):
                print(f"\n{'='*70}\nIteracion {it}/{ITERATIONS}\n{'='*70}")

                if COLD_START_EACH_ITER:
                    cold_start_hadoop_cluster()

                _sampling = True
                start_ts  = time.time()
                t = threading.Thread(
                    target=sampler_loop,
                    args=(it, start_ts, writer, fh),
                    daemon=True
                )
                t.start()

                print("Ejecutando query en Hive...")
                success, elapsed, output = execute_hive_query_remote(
                    hive_query,
                    f"{QUERY_NAME}_iter{it}_{int(start_ts)}",
                    QUERY_TIMEOUT_SECONDS
                )

                _sampling = False
                t.join(timeout=5)

                try:
                    p1 = get_power_watts(ENDPOINTS["node1"])
                    p2 = get_power_watts(ENDPOINTS["node2"])
                    p3 = get_power_watts(ENDPOINTS["node3"])
                except Exception:
                    p1 = p2 = p3 = 0.0

                hive_time = extract_hive_time_taken(output)
                ph        = None
                app_id    = extract_yarn_app_id(output)

                if app_id:
                    job_id = app_id.replace("application_", "job_")
                    print(f"Job ID: {job_id}")
                    time.sleep(3)
                    try:
                        attempts = get_attempts(job_id)
                        ph = analyze_phases(job_id, attempts)
                        print_phases(ph, it, hive_time)
                    except Exception as e:
                        print(f"Error al analizar fases: {e}")
                else:
                    print("No se encontro YARN Application ID")

                writer.writerow({
                    "query":             QUERY_NAME,
                    "iteration":         it,
                    "row_type":          "final",
                    "timestamp_iso":     datetime.now().isoformat(),
                    "power_node1_watts": f"{p1:.6f}",
                    "power_node2_watts": f"{p2:.6f}",
                    "power_node3_watts": f"{p3:.6f}",
                    "power_total_watts": f"{p1+p2+p3:.6f}",
                    "elapsed_seconds":   f"{elapsed:.3f}",
                    "job_wall_s":            ms(ph["job_wall_ms"])                      if ph else "",
                    "hive_time_taken_s":     round(hive_time, 3)                        if hive_time else "",
                    "shuffle_wall_s":        ms(ph["shuffle_ms"])                       if ph else "",
                    "MAP_cpu_node1_s":       ms(ph["map_by_node"]["node1"]["cpu_ms"])   if ph else "",
                    "MAP_cpu_node2_s":       ms(ph["map_by_node"]["node2"]["cpu_ms"])   if ph else "",
                    "MAP_cpu_node3_s":       ms(ph["map_by_node"]["node3"]["cpu_ms"])   if ph else "",
                    "MAP_wall_node1_s":      ms(ph["map_by_node"]["node1"]["wall_ms"])  if ph else "",
                    "MAP_wall_node2_s":      ms(ph["map_by_node"]["node2"]["wall_ms"])  if ph else "",
                    "MAP_wall_node3_s":      ms(ph["map_by_node"]["node3"]["wall_ms"])  if ph else "",
                    "REDUCE_cpu_node1_s":    ms(ph["red_by_node"]["node1"]["cpu_ms"])   if ph else "",
                    "REDUCE_cpu_node2_s":    ms(ph["red_by_node"]["node2"]["cpu_ms"])   if ph else "",
                    "REDUCE_cpu_node3_s":    ms(ph["red_by_node"]["node3"]["cpu_ms"])   if ph else "",
                    "REDUCE_wall_node1_s":   ms(ph["red_by_node"]["node1"]["wall_ms"])  if ph else "",
                    "REDUCE_wall_node2_s":   ms(ph["red_by_node"]["node2"]["wall_ms"])  if ph else "",
                    "REDUCE_wall_node3_s":   ms(ph["red_by_node"]["node3"]["wall_ms"])  if ph else "",
                    "SCHED_DELAY_node1_s":   ms(ph["sched_delay"]["node1"])             if ph else "",
                    "SCHED_DELAY_node2_s":   ms(ph["sched_delay"]["node2"])             if ph else "",
                    "SCHED_DELAY_node3_s":   ms(ph["sched_delay"]["node3"])             if ph else "",
                    "MAP_OVERHEAD_node1_s":  ms(ph["map_ovh"]["node1"])                 if ph else "",
                    "MAP_OVERHEAD_node2_s":  ms(ph["map_ovh"]["node2"])                 if ph else "",
                    "MAP_OVERHEAD_node3_s":  ms(ph["map_ovh"]["node3"])                 if ph else "",
                    "REDUCE_OVERHEAD_node1_s": ms(ph["red_ovh"]["node1"])               if ph else "",
                    "REDUCE_OVERHEAD_node2_s": ms(ph["red_ovh"]["node2"])               if ph else "",
                    "REDUCE_OVERHEAD_node3_s": ms(ph["red_ovh"]["node3"])               if ph else "",
                })
                fh.flush()

                print(f"{'OK' if success else 'FAILED'} | elapsed={elapsed:.2f}s | power_total={p1+p2+p3:.3f}W")
                print(f"Guardado en: {OUTPUT_CSV}")

                if not success:
                    print(f"Error output:\n{output[:800]}")

                if it < ITERATIONS:
                    print("Esperando 5s...")
                    time.sleep(5)

        except KeyboardInterrupt:
            print("\nInterrumpido por el usuario")
            _sampling = False
        except Exception as e:
            print(f"\nError fatal: {e}")
            import traceback
            traceback.print_exc()
            _sampling = False
            raise

    print(f"\nEXPERIMENTO COMPLETADO — Resultados en: {OUTPUT_CSV}")


if __name__ == "__main__":
    main()
