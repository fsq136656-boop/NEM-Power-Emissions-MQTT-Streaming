from __future__ import annotations

import os, sys, json, time, threading, queue, math, glob
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, Any, List, Iterable, Optional

import pandas as pd
import numpy as np

# ---------- Streamlit UI (app main) ----------
import streamlit as st
import pydeck as pdk

# ---------- MQTT ----------
try:
    import paho.mqtt.client as mqtt
except Exception:
    mqtt = None
    print("WARNING: paho-mqtt not installed. Subscriber/Publisher disabled.", file=sys.stderr)

# ==============================
# Global config & constants
# ==============================

# NEM only
ALLOWED_REGIONS = {"NSW1", "QLD1", "VIC1", "SA1", "TAS1"}

REGION_CENTROIDS = {
    "NSW1": (-33.5, 147.0),
    "QLD1": (-22.5, 147.0),
    "VIC1": (-37.2, 144.5),
    "SA1":  (-34.9, 138.6),
    "TAS1": (-42.0, 147.0),
}

# Columns we try to keep / standardize
CANON_COLS = {
    "ts": ["ts", "timestamp", "time", "datetime"],
    "facility_code": ["facility_code", "facility", "code", "unit_code"],
    "facility_name": ["facility_name", "name"],
    "region": ["region", "region_id", "REGIONID"],
    "fuel_tech": ["fuel_tech", "fueltech", "technology", "tech"],
    "power": ["power_mw", "power", "mw", "value"],
    "emissions": ["emissions_tonnes", "emissions", "co2e", "co2_tonnes"],
    "latitude": ["latitude", "lat"],
    "longitude": ["longitude", "lon", "lng", "longitude"],
}

# Queues / caches
EVENT_QUEUE: "queue.Queue[dict]" = queue.Queue(maxsize=100_000)
LATEST_BY_CODE: Dict[str, Dict[str, Any]] = {}     # facility_code -> latest event
MUTEX = threading.Lock()

# ==============================
# Helpers
# ==============================

def _pick_col(df: pd.DataFrame, candidates: List[str]) -> Optional[str]:
    cols = {c.lower(): c for c in df.columns}
    for c in candidates:
        if c.lower() in cols:
            return cols[c.lower()]
    return None

def _parse_ts(x) -> Optional[datetime]:
    if pd.isna(x):
        return None
    if isinstance(x, datetime):
        return x if x.tzinfo else x.replace(tzinfo=timezone.utc)
    try:
        t = pd.to_datetime(x, utc=True)
        if pd.isna(t):
            return None
        # Ensure Python datetime with tzinfo=UTC
        if isinstance(t, pd.Timestamp):
            return t.to_pydatetime()
        return t
    except Exception:
        return None

def _json_sanitize(obj):
    if isinstance(obj, (np.integer, )):
        return int(obj)
    if isinstance(obj, (np.floating, )):
        f = float(obj)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    if isinstance(obj, (np.bool_, )):
        return bool(obj)
    if isinstance(obj, (pd.Timestamp, )):
        return obj.to_pydatetime().isoformat()
    if isinstance(obj, datetime):
        if obj.tzinfo is None:
            obj = obj.replace(tzinfo=timezone.utc)
        return obj.isoformat()
    return obj

def _infer_net(region: str) -> Optional[str]:
    if not isinstance(region, str):
        return None
    r = region.upper()
    if r in ALLOWED_REGIONS:
        return "NEM"
    return None

def _in_allowed_region(region: Any) -> bool:
    if not isinstance(region, str):
        return False
    return region.upper() in ALLOWED_REGIONS

def _to_float(x) -> Optional[float]:
    try:
        if pd.isna(x):
            return None
        f = float(x)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    except Exception:
        return None

def _to_str(x) -> Optional[str]:
    try:
        if pd.isna(x):
            return None
        s = str(x).strip()
        return s if s else None
    except Exception:
        return None

# ==============================
# CSV loaders (replay sources)
# ==============================

def load_clean_csv_events(path: str) -> pd.DataFrame:
    """
    Load wide-clean CSV and return a normalized long-like table containing:
    ts, facility_code, facility_name, region, fuel_tech, power, emissions, latitude, longitude

    IMPORTANT PATCH:
    ---------------
    - KEEP zero-power/emissions events (no filtering value <= 0).
    - ONLY NEM regions.
    """
    df = pd.read_csv(path)
    # Map columns
    mapping = {}
    for k, cands in CANON_COLS.items():
        col = _pick_col(df, cands)
        if col:
            mapping[k] = col

    required = ["ts", "facility_code", "region"]
    for r in required:
        if r not in mapping:
            raise ValueError(f"[CLEAN_CSV] missing required column for '{r}' in {path}")

    keep_cols = [mapping[x] for x in mapping.keys()]
    out = df[keep_cols].copy()

    # Normalize ts
    out.rename(columns={mapping["ts"]: "ts"}, inplace=True)
    out["ts"] = out["ts"].apply(_parse_ts)
    out = out.dropna(subset=["ts"])

    # Normalize text cols
    if "facility_code" in mapping:
        out.rename(columns={mapping["facility_code"]: "facility_code"}, inplace=True)
        out["facility_code"] = out["facility_code"].apply(_to_str)

    if "facility_name" in mapping:
        out.rename(columns={mapping["facility_name"]: "facility_name"}, inplace=True)
        out["facility_name"] = out["facility_name"].apply(_to_str)
    else:
        out["facility_name"] = None

    if "fuel_tech" in mapping:
        out.rename(columns={mapping["fuel_tech"]: "fuel_tech"}, inplace=True)
        out["fuel_tech"] = out["fuel_tech"].apply(_to_str)
    else:
        out["fuel_tech"] = None

    out.rename(columns={mapping["region"]: "region"}, inplace=True)
    out["region"] = out["region"].apply(lambda r: str(r).upper() if pd.notna(r) else None)
    out = out[out["region"].apply(_in_allowed_region)]

    # numeric
    if "power" in mapping:
        out.rename(columns={mapping["power"]: "power"}, inplace=True)
        out["power"] = out["power"].apply(_to_float)
    else:
        out["power"] = None

    if "emissions" in mapping:
        out.rename(columns={mapping["emissions"]: "emissions"}, inplace=True)
        out["emissions"] = out["emissions"].apply(_to_float)
    else:
        out["emissions"] = None

    # geo (optional)
    if "latitude" in mapping:
        out.rename(columns={mapping["latitude"]: "latitude"}, inplace=True)
        out["latitude"] = out["latitude"].apply(_to_float)
    else:
        out["latitude"] = None

    if "longitude" in mapping:
        out.rename(columns={mapping["longitude"]: "longitude"}, inplace=True)
        out["longitude"] = out["longitude"].apply(_to_float)
    else:
        out["longitude"] = None

    # PATCH: DO NOT drop zero or negative values; keep them for publishing
    # out = out[out["power"] > 0]  # <-- removed per Q&A clarification

    out = out.dropna(subset=["facility_code"])
    out = out.sort_values(["ts", "facility_code"]).reset_index(drop=True)
    return out


def load_facility_dir_events(dir_path: str) -> pd.DataFrame:
    """
    Load per-facility CSVs under DATA_DIR and normalize columns to the same schema.
    Only rows in ALLOWED_REGIONS (NEM) are kept.
    """
    p = Path(dir_path)
    if not p.exists():
        raise FileNotFoundError(f"DATA_DIR not found: {dir_path}")

    frames = []
    for csv_path in sorted(glob.glob(str(p / "*.csv"))):
        try:
            df = pd.read_csv(csv_path)
            mapping = {}
            for k, cands in CANON_COLS.items():
                col = _pick_col(df, cands)
                if col:
                    mapping[k] = col
            # minimal required columns
            if not all(k in mapping for k in ["ts", "facility_code", "region"]):
                continue

            g = df[[mapping[c] for c in mapping]].copy()

            # normalize
            g.rename(columns={mapping["ts"]: "ts"}, inplace=True)
            g["ts"] = g["ts"].apply(_parse_ts)
            g = g.dropna(subset=["ts"])

            g.rename(columns={mapping["facility_code"]: "facility_code"}, inplace=True)
            g["facility_code"] = g["facility_code"].apply(_to_str)
            g = g.dropna(subset=["facility_code"])

            g.rename(columns={mapping["region"]: "region"}, inplace=True)
            g["region"] = g["region"].apply(lambda r: str(r).upper() if pd.notna(r) else None)
            g = g[g["region"].apply(_in_allowed_region)]

            if "facility_name" in mapping:
                g.rename(columns={mapping["facility_name"]: "facility_name"}, inplace=True)
                g["facility_name"] = g["facility_name"].apply(_to_str)
            else:
                g["facility_name"] = None

            if "fuel_tech" in mapping:
                g.rename(columns={mapping["fuel_tech"]: "fuel_tech"}, inplace=True)
                g["fuel_tech"] = g["fuel_tech"].apply(_to_str)
            else:
                g["fuel_tech"] = None

            if "power" in mapping:
                g.rename(columns={mapping["power"]: "power"}, inplace=True)
                g["power"] = g["power"].apply(_to_float)
            else:
                g["power"] = None

            if "emissions" in mapping:
                g.rename(columns={mapping["emissions"]: "emissions"}, inplace=True)
                g["emissions"] = g["emissions"].apply(_to_float)
            else:
                g["emissions"] = None

            if "latitude" in mapping:
                g.rename(columns={mapping["latitude"]: "latitude"}, inplace=True)
                g["latitude"] = g["latitude"].apply(_to_float)
            else:
                g["latitude"] = None

            if "longitude" in mapping:
                g.rename(columns={mapping["longitude"]: "longitude"}, inplace=True)
                g["longitude"] = g["longitude"].apply(_to_float)
            else:
                g["longitude"] = None

            frames.append(g)
        except Exception as e:
            print(f"[DATA_DIR] skip {csv_path}: {e}", file=sys.stderr)
            continue

    if not frames:
        raise RuntimeError(f"No valid facility CSVs in {dir_path}")

    out = pd.concat(frames, ignore_index=True)
    out = out.sort_values(["ts", "facility_code"]).reset_index(drop=True)
    return out

# ==============================
# MQTT Subscriber (thread)
# ==============================

def _make_mqtt_client() -> Optional[mqtt.Client]:
    if mqtt is None:
        return None
    # version-tolerant client for paho-mqtt 2.x / 1.x
    try:
        if hasattr(mqtt, "CallbackAPIVersion"):
            try:
                client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
            except Exception:
                client = mqtt.Client()
        else:
            client = mqtt.Client()
    except Exception:
        client = mqtt.Client()
    return client

def start_mqtt_subscriber(broker: str, port: int, topic: str):
    client = _make_mqtt_client()
    if client is None:
        print("paho-mqtt missing, subscriber not started.", file=sys.stderr)
        return

    def on_connect(cl, userdata, flags, rc, properties=None):
        # normalize rc across versions
        try:
            rc_int = int(rc if not hasattr(rc, "value") else int(rc.value))
        except Exception:
            rc_int = 0
        if rc_int == 0:
            cl.subscribe(topic, qos=0)
            print(f"[SUB] connected and subscribed to {topic}")
        else:
            print(f"[SUB] connect failed rc={rc_int}", file=sys.stderr)

    def on_message(cl, userdata, msg):
        try:
            payload = msg.payload.decode("utf-8", errors="ignore")
            data = json.loads(payload)
            # accept two shapes: single event or frame event
            if isinstance(data, dict) and "frame" in data and isinstance(data["frame"], list):
                for ev in data["frame"]:
                    EVENT_QUEUE.put_nowait(ev)
            else:
                EVENT_QUEUE.put_nowait(data)
        except Exception as e:
            print(f"[SUB] bad message: {e}", file=sys.stderr)

    client.on_connect = on_connect
    client.on_message = on_message

    try:
        client.connect(broker, int(port), keepalive=30)
    except Exception as e:
        print(f"[SUB] connect error: {e}", file=sys.stderr)
        return

    th = threading.Thread(target=client.loop_forever, name="mqtt-sub", daemon=True)
    th.start()

# ==============================
# MQTT Publisher (thread)
# ==============================

def _emit_single_messages(client: mqtt.Client, topic: str, df_events: pd.DataFrame):
    """
    Emit one JSON per (ts, facility_code) in event-time order with 0.1s gap.
    """
    # optional dedup by power (NOT required; default off)
    dedup = os.environ.get("OPT_DEDUP_SAME_POWER", "0") == "1"
    last_by_code: Dict[str, Any] = {}

    cols = df_events.columns
    for _, row in df_events.iterrows():
        ts = row.get("ts")
        if isinstance(ts, pd.Timestamp):
            ts = ts.to_pydatetime()
        elif not isinstance(ts, datetime):
            ts = _parse_ts(ts)

        ev = {
            "ts": ts,
            "facility_code": row.get("facility_code"),
            "facility_name": row.get("facility_name"),
            "region": row.get("region"),
            "network": _infer_net(row.get("region")),
            "fuel_tech": row.get("fuel_tech"),
            "power": row.get("power"),
            "emissions": row.get("emissions"),
            "latitude": row.get("latitude"),
            "longitude": row.get("longitude"),
        }

        # dedup identical power consecutively (optional)
        if dedup:
            code = ev["facility_code"]
            p = ev["power"]
            if code in last_by_code and last_by_code[code] == p:
                continue
            last_by_code[code] = p

        payload = json.dumps(ev, default=_json_sanitize, ensure_ascii=False)
        try:
            client.publish(topic, payload, qos=0)
        except Exception as e:
            print(f"[PUB] publish error: {e}", file=sys.stderr)
        time.sleep(0.1)  # hard requirement


def start_replay_loop(broker: str, port: int, topic: str,
                      data_dir: Optional[str], clean_csv: Optional[str]):
    client = _make_mqtt_client()
    if client is None:
        print("paho-mqtt missing, publisher not started.", file=sys.stderr)
        return

    def on_connect(cl, userdata, flags, rc, properties=None):
        try:
            rc_int = int(rc if not hasattr(rc, "value") else int(rc.value))
        except Exception:
            rc_int = 0
        if rc_int == 0:
            print(f"[PUB] connected to {broker}:{port}")
        else:
            print(f"[PUB] connect failed rc={rc_int}", file=sys.stderr)

    client.on_connect = on_connect

    try:
        client.connect(broker, int(port), keepalive=30)
    except Exception as e:
        print(f"[PUB] connect error: {e}", file=sys.stderr)
        return

    def loop():
        while True:
            try:
                if data_dir and Path(data_dir).exists():
                    df = load_facility_dir_events(data_dir)
                elif clean_csv and Path(clean_csv).exists():
                    df = load_clean_csv_events(clean_csv)
                else:
                    print("[PUB] No valid DATA_DIR or CLEAN_CSV. Sleeping 60s.", file=sys.stderr)
                    time.sleep(60)
                    continue

                # ensure sorting
                df = df.sort_values(["ts", "facility_code"]).reset_index(drop=True)
                print(f"[PUB] replay start: {len(df)} events from "
                      f"{df['ts'].min()} .. {df['ts'].max()} (NEM only)")
                _emit_single_messages(client, topic, df)
                print("[PUB] replay finished. Sleeping 60s.")
                time.sleep(60)  # Task 5 clarification: wait 60s then replay
            except Exception as e:
                print(f"[PUB] loop error: {e}", file=sys.stderr)
                time.sleep(5)

    th = threading.Thread(target=loop, name="mqtt-pub", daemon=True)
    th.start()

# ==============================
# UI state & reducer
# ==============================

def drain_queue_to_latest():
    """Drain EVENT_QUEUE and update LATEST_BY_CODE."""
    updated = 0
    try:
        while True:
            ev = EVENT_QUEUE.get_nowait()
            code = _to_str(ev.get("facility_code"))
            if not code:
                continue

            # Normalize fields
            ts = _parse_ts(ev.get("ts"))
            region = _to_str(ev.get("region"))
            if not _in_allowed_region(region or ""):
                continue

            row = {
                "facility_code": code,
                "facility_name": _to_str(ev.get("facility_name")),
                "ts": ts,
                "region": region,
                "network": _infer_net(region),
                "fuel_tech": _to_str(ev.get("fuel_tech")),
                "power": _to_float(ev.get("power")),
                "emissions": _to_float(ev.get("emissions")),
                "latitude": _to_float(ev.get("latitude")),
                "longitude": _to_float(ev.get("longitude")),
            }
            with MUTEX:
                # keep the most recent by ts
                cur = LATEST_BY_CODE.get(code)
                if cur is None or (row["ts"] and (cur.get("ts") is None or row["ts"] > cur.get("ts"))):
                    LATEST_BY_CODE[code] = row
                    updated += 1
    except queue.Empty:
        pass
    return updated

def build_live_df() -> pd.DataFrame:
    with MUTEX:
        if not LATEST_BY_CODE:
            return pd.DataFrame(columns=[
                "facility_code","facility_name","ts","region","network","fuel_tech",
                "power","emissions","latitude","longitude"
            ])
        return pd.DataFrame(LATEST_BY_CODE.values())

# ==============================
# Streamlit App
# ==============================

def main():
    st.set_page_config(page_title="NEM Power+Emissions (MQTT)", layout="wide")
    st.title("NEM Power & Emissions — MQTT Live Map")

    # Env
    broker = os.environ.get("MQTT_BROKER", "broker.emqx.io")
    port = int(os.environ.get("MQTT_PORT", "1883"))
    topic = os.environ.get("MQTT_TOPIC", "comp5339/yourid/power_emissions")

    data_dir = os.environ.get("DATA_DIR")
    clean_csv = os.environ.get("CLEAN_CSV")
    meta_csv  = os.environ.get("META_CSV")

    mqtt_on = os.environ.get("MQTT_ON", "0") == "1"
    publish_on = os.environ.get("MQTT_PUBLISH_ON", "0") == "1"
    show_debug = os.environ.get("SHOW_UI_DEBUG", "0") == "1"

    with st.sidebar:
        st.subheader("Config")
        st.text(f"Broker: {broker}:{port}")
        st.text(f"Topic : {topic}")
        if data_dir:  st.text(f"DATA_DIR : {data_dir}")
        if clean_csv: st.text(f"CLEAN_CSV: {clean_csv}")
        if meta_csv:  st.text(f"META_CSV : {meta_csv}")

        st.markdown("---")
        filt_region = st.multiselect("Regions", sorted(list(ALLOWED_REGIONS)),
                                     default=sorted(list(ALLOWED_REGIONS)))
        metric = st.radio("Size/Color metric", ["power", "emissions"], index=0, horizontal=True)
        st.caption("Tip: 0 values are kept and rendered (per spec).")

    # Threads
    if mqtt_on:
        start_mqtt_subscriber(broker, port, topic)
    if publish_on:
        start_replay_loop(broker, port, topic, data_dir, clean_csv)

    # Main loop (simple polling)
    info = st.empty()
    map_slot = st.empty()
    table_slot = st.empty()

    while True:
        n_upd = drain_queue_to_latest()
        df = build_live_df()
        if not df.empty:
            # Filter region
            df = df[df["region"].isin(filt_region)]

            # Fallback coords to region centroids if missing (so we still see something)
            def with_coords(row):
                lat = row.get("latitude")
                lon = row.get("longitude")
                if lat is None or lon is None:
                    c = REGION_CENTROIDS.get(row.get("region"))
                    if c:
                        row["latitude"], row["longitude"] = c[0], c[1]
                return row
            df = df.apply(with_coords, axis=1)

            # Visual encodings
            val = df[metric].fillna(0.0).astype(float)
            # size: sqrt scaling (cap 50)
            size = (np.sqrt(np.abs(val)) * 6.0).clip(2, 50)
            # simple color ramp: low→high
            # (power: darker with higher; emissions: same scale)
            color = np.vstack([
                (val > 0).astype(int) * 20 + 30,    # R
                (val > 0).astype(int) * 90 + 80,    # G
                (val > 0).astype(int) * 160 + (val.clip(0, 2000)/2000*80),  # B
            ]).T.astype(int)
            df["_size"] = size
            df["_color"] = color.tolist()

            tooltip = {
                "html": "<b>{facility_name}</b> ({facility_code})<br/>"
                        "Region: {region} / {network}<br/>"
                        "Tech: {fuel_tech}<br/>"
                        "TS: {ts}<br/>"
                        f"{metric.title()}: " + "{"+metric+"}",
                "style": {"backgroundColor": "steelblue", "color": "white"}
            }

            layer = pdk.Layer(
                "ScatterplotLayer",
                data=df[["latitude","longitude","_size","_color","facility_name","facility_code",
                         "region","network","fuel_tech","ts", metric]],
                get_position="[longitude, latitude]",
                get_fill_color="_color",
                get_radius="_size",
                pickable=True,
                radius_min_pixels=2,
                radius_max_pixels=60,
            )

            # center on median coords or a region default
            if len(df) > 0:
                lat0 = float(df["latitude"].median())
                lon0 = float(df["longitude"].median())
            else:
                lat0, lon0 = -33.5, 147.0

            view_state = pdk.ViewState(latitude=lat0, longitude=lon0, zoom=4.2, bearing=0, pitch=0)
            r = pdk.Deck(layers=[layer], initial_view_state=view_state, tooltip=tooltip)
            map_slot.pydeck_chart(r)

            # KPIs
            c1, c2, c3, c4 = st.columns(4)
            with c1: st.metric("Facilities", f"{len(df):,}")
            with c2: st.metric("Latest TS", str(pd.to_datetime(df["ts"]).max()))
            with c3: st.metric("Σ Power", f"{pd.to_numeric(df['power'], errors='coerce').fillna(0).sum():,.2f} MW")
            with c4: st.metric("Σ Emissions", f"{pd.to_numeric(df['emissions'], errors='coerce').fillna(0).sum():,.2f} t")

            if show_debug:
                info.info(f"Queue drained: +{n_upd}  |  Live rows: {len(df)}")
                table_slot.dataframe(df.sort_values("ts", ascending=False).head(20))
        else:
            map_slot.write("Waiting for events…")
            if show_debug:
                info.info(f"Queue drained: +{n_upd}  |  Live rows: 0")

        # simple UI tick
        time.sleep(0.5)


if __name__ == "__main__":
    main()
