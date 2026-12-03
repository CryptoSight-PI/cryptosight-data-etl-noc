# Live visualizer for curated measurements.
# Reads curated objects from S3 (if BUCKET_CURATED set) or from local directory LOCAL_BUCKET_DIR
# and plots the three latency fields over time. Updates every few seconds.

import os
import json
import time
from datetime import datetime, timezone, timedelta
try:
    from zoneinfo import ZoneInfo
    _LOCAL_TZ = ZoneInfo("America/Sao_Paulo")
except Exception:
    _LOCAL_TZ = timezone(timedelta(hours=-3))
import threading

import matplotlib.pyplot as plt
import matplotlib.dates as mdates

try:
    import boto3
except Exception:
    boto3 = None

LOCAL_BUCKET_DIR = os.getenv("LOCAL_BUCKET_DIR", "./bucket_raw")
BUCKET_CURATED = os.getenv("BUCKET_CURATED") or os.getenv("BUCKET_GOLD")
S3_ENDPOINT = os.getenv("S3_ENDPOINT")

LOCK = threading.Lock()

def list_curated_keys_local(prefix="medicoes/"):
    base = os.path.join(LOCAL_BUCKET_DIR, prefix)
    keys = []
    if not os.path.exists(base):
        return keys
    for root, _, files in os.walk(base):
        for f in files:
            full = os.path.join(root, f)
            chave = os.path.relpath(full, start=LOCAL_BUCKET_DIR).replace(os.path.sep, "/")
            keys.append(chave)
    return sorted(keys)

def read_json_local(key):
    caminho = os.path.join(LOCAL_BUCKET_DIR, key)
    with open(caminho, "r", encoding="utf-8") as f:
        return json.load(f)

def read_json_s3(s3, key):
    resp = s3.get_object(Bucket=BUCKET_CURATED, Key=key)
    return json.loads(resp["Body"].read().decode("utf-8"))

def fetch_recent(n=200):
    records = []
    if BUCKET_CURATED and boto3:
        s3 = boto3.client("s3")
        # list objects with prefix
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=BUCKET_CURATED, Prefix="medicoes/"):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                try:
                    r = read_json_s3(s3, key)
                    records.append(r)
                except Exception:
                    pass
    else:
        keys = list_curated_keys_local()
        for k in keys[-n:]:
            try:
                r = read_json_local(k)
                records.append(r)
            except Exception:
                pass

    return records

def parse_ts(s):
    if not s:
        return None
    try:
        # Parse ISO timestamps. If timestamp ends with 'Z' it's UTC — convert
        # to local timezone (America/Sao_Paulo) for display. Return a naive
        # datetime in local time because matplotlib expects naive datetimes
        # in the local timezone.
        if s.endswith("Z"):
            # make aware UTC
            utc_dt = datetime.fromisoformat(s.rstrip("Z")).replace(tzinfo=timezone.utc)
            local_dt = utc_dt.astimezone(_LOCAL_TZ)
            return local_dt.replace(tzinfo=None)
        # otherwise try fromisoformat which may include offset; if aware, convert
        parsed = datetime.fromisoformat(s)
        if parsed.tzinfo is not None:
            return parsed.astimezone(_LOCAL_TZ).replace(tzinfo=None)
        return parsed
    except Exception:
        try:
            # fallback for strict Z-formatted strings
            dt = datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ")
            dt = dt.replace(tzinfo=timezone.utc).astimezone(_LOCAL_TZ).replace(tzinfo=None)
            return dt
        except Exception:
            return None

def run_plot():
    plt.ion()
    fig, ax = plt.subplots()
    ax.set_title("Latências (pool, dns, gateway)")
    ax.xaxis.set_major_formatter(mdates.DateFormatter('%H:%M:%S'))

    while True:
        records = fetch_recent(500)
        times = []
        pool = []
        dns = []
        gw = []
        for r in records:
            ts = r.get("timestamp_medicao") or r.get("timestamp-medicao")
            dt = parse_ts(ts)
            if not dt:
                continue
            times.append(dt)
            pool.append(r.get("latencia_pool"))
            dns.append(r.get("latencia_dns"))
            gw.append(r.get("latencia_gateway"))

        ax.clear()
        ax.plot(times, pool, label="pool")
        ax.plot(times, dns, label="dns")
        ax.plot(times, gw, label="gateway")
        ax.legend()
        ax.set_xlabel("Hora")
        ax.set_ylabel("ms")
        fig.autofmt_xdate()
        plt.pause(2)

if __name__ == '__main__':
    print("Iniciando visualizador ao vivo. Feche a janela ou Ctrl-C para sair.")
    try:
        run_plot()
    except KeyboardInterrupt:
        print("Encerrando visualizador.")
