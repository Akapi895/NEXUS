from __future__ import annotations

import csv, io, json, os, sys, time, traceback
from pathlib import Path
from typing import Any

import streamlit as st
from minio import Minio
from minio.commonconfig import CopySource
from minio.error import S3Error

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

MINIO_EP = os.getenv("MINIO_ENDPOINT", "minio-1:9000").removeprefix("http://").removeprefix("https://")
BUCKET = os.getenv("NEXUS_BUCKET", "nexus-lakehouse")
CSV_SRC = Path(os.getenv("NEXUS_TPCDI_DATASET_ROOT", "/data/datasets/tpcdi_sf3"))
LAYERS = ["bronze", "silver", "gold"]

st.set_page_config(page_title="NEXUS Pipeline", layout="wide")

# ---------------------------------------------------------------------------
# MinIO helpers
# ---------------------------------------------------------------------------
def _mc():
    return Minio(MINIO_EP, access_key="minioadmin", secret_key="minioadmin", secure=False)

def _list(prefix: str, rec=True) -> list:
    try: return list(_mc().list_objects(BUCKET, prefix=prefix, recursive=rec))
    except S3Error: return []

def _ds_count(layer: str, ds: str) -> int:
    return sum(1 for o in _list(f"{layer}/{ds}/") if not o.is_dir)

def _layer_ds(layer: str) -> set[str]:
    ds = set()
    for o in _list(f"{layer}/"): 
        p = o.object_name.split("/")
        if len(p) >= 2 and p[1]: ds.add(p[1])
    return ds

def _layer_objs(layer: str) -> int:
    return sum(1 for o in _list(f"{layer}/") if not o.is_dir)

def _layer_size(layer: str) -> int:
    return sum(o.size for o in _list(f"{layer}/") if not o.is_dir)

def _del_layer(layer: str) -> int:
    c, n = _mc(), 0
    try:
        for o in c.list_objects(BUCKET, prefix=f"{layer}/", recursive=True):
            c.remove_object(BUCKET, o.object_name); n += 1
    except S3Error: pass
    return n

def _del_ds(ds: str) -> dict:
    r = {}
    for l in LAYERS:
        c = _mc(); n = 0
        try:
            for o in c.list_objects(BUCKET, prefix=f"{l}/{ds}/", recursive=True):
                c.remove_object(BUCKET, o.object_name); n += 1
        except S3Error: pass
        r[l] = n
    return r

def _fetch_jsonl(prefix: str) -> list[dict]:
    c = _mc(); rows: list[dict] = []
    try:
        for o in c.list_objects(BUCKET, prefix=prefix, recursive=True):
            if o.is_dir: continue
            data = c.get_object(BUCKET, o.object_name).read().decode("utf-8", errors="replace")
            for line in data.splitlines():
                line = line.strip()
                if line:
                    try: rows.append(json.loads(line))
                    except json.JSONDecodeError: pass
    except S3Error: pass
    return rows


def _bronze_to_silver(ds: str) -> dict:
    st = time.time(); in_rows = 0; out_rows = 0; err_rows = 0
    buf = io.BytesIO()
    for row in _fetch_jsonl(f"bronze/{ds}/"):
        in_rows += 1
        payload = row.get("payload", row)
        if isinstance(payload, dict) and payload.get("_parse_errors"):
            err_rows += 1; continue
        clean = {}
        for k, v in payload.items():
            if isinstance(k, str) and k.startswith("_"): continue
            if isinstance(v, str): v = v.strip()
            clean[k] = v
        out = {
            "_nexus_record_id": row.get("_nexus_record_id", f"{ds}-{in_rows}"),
            "_nexus_ingested_at": row.get("_nexus_ingested_at", ""),
            "payload": clean,
        }
        buf.write((json.dumps(out, ensure_ascii=False) + "\n").encode())
        out_rows += 1
    data = buf.getvalue()
    if data:
        _mc().put_object(BUCKET, f"silver/{ds}/data.jsonl", io.BytesIO(data), len(data))
    return {"dataset": ds, "rows_in": in_rows, "rows_out": out_rows, "errors_dropped": err_rows, "elapsed": f"{time.time()-st:.1f}s"}


def _silver_to_gold(ds: str) -> dict:
    st = time.time(); groups: dict[str, dict] = {}
    for row in _fetch_jsonl(f"silver/{ds}/"):
        payload = row.get("payload", row)
        if not isinstance(payload, dict) or not payload: continue
        keys = [k for k in payload if not (isinstance(k, str) and k.startswith("_"))]
        if not keys: continue
        dim_key = json.dumps({k: payload[k] for k in keys[:3]}, default=str, ensure_ascii=False)
        if dim_key not in groups:
            groups[dim_key] = {"dimensions": {k: payload[k] for k in keys[:3]}, "count": 0, "numeric_cols": {}}
        g = groups[dim_key]
        g["count"] += 1
        for k in keys:
            try:
                v = float(payload[k])
                if k not in g["numeric_cols"]: g["numeric_cols"][k] = {"sum": 0.0, "min": v, "max": v, "cnt": 0}
                g["numeric_cols"][k]["sum"] += v
                g["numeric_cols"][k]["min"] = min(g["numeric_cols"][k]["min"], v)
                g["numeric_cols"][k]["max"] = max(g["numeric_cols"][k]["max"], v)
                g["numeric_cols"][k]["cnt"] += 1
            except (ValueError, TypeError): pass
    buf = io.BytesIO(); count = 0
    for g in groups.values():
        out = {"dimensions": g["dimensions"], "record_count": g["count"]}
        for col, stats in g["numeric_cols"].items():
            if stats["cnt"] > 0:
                out[f"sum_{col}"] = stats["sum"]
                out[f"avg_{col}"] = stats["sum"] / stats["cnt"]
                out[f"min_{col}"] = stats["min"]
                out[f"max_{col}"] = stats["max"]
        buf.write((json.dumps(out, ensure_ascii=False) + "\n").encode()); count += 1
    data = buf.getvalue()
    if data:
        _mc().put_object(BUCKET, f"gold/{ds}/data.jsonl", io.BytesIO(data), len(data))
    return {"dataset": ds, "groups": count, "elapsed": f"{time.time()-st:.1f}s"}

def _fmt(size: int) -> str:
    for u in ("B","KB","MB","GB"):
        if size < 1024: return f"{size:.1f} {u}"
        size /= 1024
    return f"{size:.1f} TB"

def _j(obj) -> str:
    return json.dumps(obj, indent=2, default=str, ensure_ascii=False) if isinstance(obj, dict) else str(obj)

# ---------------------------------------------------------------------------
# Source datasets
# ---------------------------------------------------------------------------
def _csv_ds() -> list[str]:
    if not CSV_SRC.exists(): return []
    return sorted(d.name for d in CSV_SRC.iterdir() if d.is_dir())

def _csv_rows(ds: str) -> int:
    d = CSV_SRC / ds
    if not d.exists(): return 0
    n = 0
    for f in d.glob("*.csv"):
        with f.open(encoding="utf-8-sig") as fh: n += sum(1 for _ in fh) - 1
    return max(n, 0)

# ---------------------------------------------------------------------------
# Actions
# ---------------------------------------------------------------------------
def _ingest(ds: str) -> dict:
    d = CSV_SRC / ds; c = _mc(); up = 0; tr = 0; st = time.time()
    for cf in sorted(d.glob("*.csv")):
        buf = io.BytesIO(); rc = 0
        with cf.open("r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                buf.write((json.dumps({"payload": {k:v for k,v in row.items()}}, ensure_ascii=False)+"\n").encode()); rc += 1
        data = buf.getvalue()
        if data:
            c.put_object(BUCKET, f"bronze/{ds}/{cf.stem}.jsonl", io.BytesIO(data), len(data))
            up += 1; tr += rc
    return {"dataset": ds, "files": up, "rows": tr, "elapsed": f"{time.time()-st:.1f}s"}

def _ingest_all() -> dict:
    r = {}; tr = 0; tf = 0
    for ds in _csv_ds():
        x = _ingest(ds); r[ds] = x; tr += x["rows"]; tf += x["files"]
    return {"datasets": len(r), "total_rows": tr, "total_files": tf, "per_dataset": r}

def _b2s_all() -> dict:
    r = {}; tc = 0; te = 0
    for ds in _layer_ds("bronze"):
        x = _bronze_to_silver(ds); r[ds] = x; tc += x.get("rows_out", 0); te += x.get("errors_dropped", 0)
    return {"datasets": len(r), "total_rows": tc, "errors_dropped": te, "per_dataset": r}


def _s2g_all() -> dict:
    r = {}; tc = 0
    for ds in _layer_ds("silver"):
        x = _silver_to_gold(ds); r[ds] = x; tc += x.get("groups", 0)
    return {"datasets": len(r), "total_groups": tc, "per_dataset": r}

def _clear_all() -> dict:
    n = sum(_del_layer(l) for l in LAYERS)
    return {"objects_deleted": n}

# ---------------------------------------------------------------------------
# UI
# ---------------------------------------------------------------------------
st.title("NEXUS Pipeline — MinIO (S3)")
st.caption("Medallion: CSV → Bronze → Silver → Gold  |  Bucket: `data-lake-raw`")

csv_ds = _csv_ds()
if not csv_ds:
    st.error("No CSV sources. Run: `python -m cli.nexus generate tpcdi --scale-factor 3`")
    st.stop()

# ---------------------------------------------------------------------------
# Pipeline status table
# ---------------------------------------------------------------------------
st.subheader("Datasets")

bronze_ds = _layer_ds("bronze")
silver_ds = _layer_ds("silver")
gold_ds   = _layer_ds("gold")

rows = []
for ds in sorted(set(csv_ds) | bronze_ds | silver_ds | gold_ds):
    rows.append({
        "Dataset": ds,
        "CSV rows": f"{_csv_rows(ds):,}",
        "Bronze": _ds_count("bronze", ds),
        "Silver": _ds_count("silver", ds),
        "Gold": _ds_count("gold", ds),
    })

total_csv = sum(_csv_rows(d) for d in csv_ds)
total_b = _layer_objs("bronze"); total_s = _layer_objs("silver"); total_g = _layer_objs("gold")

st.dataframe(
    rows,
    column_config={
        "Dataset": st.column_config.TextColumn("Dataset", width="medium"),
        "CSV rows": st.column_config.TextColumn("CSV rows", width="small"),
        "Bronze": st.column_config.ProgressColumn("Bronze", format="%d", min_value=0, max_value=max(total_b, 1)),
        "Silver": st.column_config.ProgressColumn("Silver", format="%d", min_value=0, max_value=max(total_s, 1)),
        "Gold": st.column_config.ProgressColumn("Gold", format="%d", min_value=0, max_value=max(total_g, 1)),
    },
    hide_index=True,
    use_container_width=True,
)
st.caption(f"{len(csv_ds)} datasets  |  {total_csv:,} CSV rows  |  Bronze: {total_b}  |  Silver: {total_s}  |  Gold: {total_g}")

# ---------------------------------------------------------------------------
# Pipeline buttons
# ---------------------------------------------------------------------------
st.divider()
st.subheader("Pipeline")

c1, c2, c3, c4 = st.columns(4)
with c1:
    ing_btn  = st.button("1. Ingest CSV → Bronze", use_container_width=True)
with c2:
    b2s_btn  = st.button("2. Bronze → Silver (clean)", use_container_width=True, disabled=total_b == 0)
with c3:
    s2g_btn  = st.button("3. Silver → Gold (aggregate)", use_container_width=True, disabled=total_s == 0)
with c4:
    full_btn = st.button(" Run Full Pipeline", type="primary", use_container_width=True)

c5, c6 = st.columns(2)
with c5:
    if st.button("Refresh", use_container_width=True): st.rerun()
with c6:
    clear_btn = st.button("Clear ALL Data", type="secondary", use_container_width=True)

# ---------------------------------------------------------------------------
# Session state
# ---------------------------------------------------------------------------
for k in ["ing", "b2s", "s2g", "full", "clear"]:
    if k not in st.session_state: st.session_state[k] = None

if ing_btn:
    with st.spinner("Ingesting all CSV → MinIO Bronze ..."):
        st.session_state.ing = _ingest_all(); st.rerun()

if b2s_btn:
    with st.spinner("Transforming Bronze → Silver ..."):
        st.session_state.b2s = _b2s_all(); st.rerun()

if s2g_btn:
    with st.spinner("Aggregating Silver → Gold ..."):
        st.session_state.s2g = _s2g_all(); st.rerun()

if full_btn:
    steps = [
        ("Ingest CSV → Bronze", _ingest_all),
        ("Transform Bronze → Silver", _b2s_all),
        ("Aggregate Silver → Gold", _s2g_all),
    ]
    st.session_state.full = {}
    bar = st.progress(0, text="Starting ...")
    sp = st.empty()
    for i, (n, f) in enumerate(steps):
        sp.info(f"**{n}** ...")
        try: r = f()
        except Exception as e: r = {"error": str(e)}
        st.session_state.full[n] = r
        bar.progress((i+1)/3, text=f"{n} — {'OK' if 'error' not in r else 'FAILED'}")
    sp.success("Pipeline complete")
    bar.empty()
    st.rerun()

if clear_btn:
    st.session_state.clear = _clear_all(); st.rerun()

# ---------------------------------------------------------------------------
# Log area
# ---------------------------------------------------------------------------
st.divider()
st.subheader("Logs")

t1, t2, t3, t4, t5 = st.tabs(["Ingest", "B→S", "S→G", "Full Pipeline", "Clear"])

def _show(tab, r):
    with tab:
        if r is None: st.info("No run yet."); return
        ok = isinstance(r, dict) and "error" not in r
        st.success("OK") if ok else st.error("FAILED")
        st.code(_j(r), language="json")

_show(t1, st.session_state.ing)
_show(t2, st.session_state.b2s)
_show(t3, st.session_state.s2g)
_show(t4, st.session_state.full)
_show(t5, st.session_state.clear)
