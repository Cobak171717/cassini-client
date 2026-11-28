"""AllThingsTalk (Verhaert) -> PostgreSQL client.

    python att_client.py assets              # list device assets (checks token)
    python att_client.py backfill [--days 7] # HTTP history only
    python att_client.py run                 # backfill, then MQTT live with auto-reconnect
    python att_client.py mock [--count 50] [--every 0]   # fake observations, simulated=1
    python att_client.py reprocess           # rebuild observations/acoustic/impulses from raw_messages
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import random
import re
import ssl
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import requests
from dotenv import load_dotenv

import decoder
from db import DB, PAYLOAD_FORMATS, iso, normalize_ts, parse_ts, utcnow

log = logging.getLogger("att")


class Config:
    def __init__(self, need_token: bool = True):
        load_dotenv()
        self.host = os.getenv("ATT_API_HOST", "verhaert.allthingstalk.io").strip()
        self.device_id = os.getenv("ATT_DEVICE_ID", "").strip()
        self.token = os.getenv("ATT_TOKEN", "").strip()
        self.mqtt_host = os.getenv("ATT_MQTT_HOST", self.host).strip()
        self.mqtt_port = int(os.getenv("ATT_MQTT_PORT", "8883"))
        self.mqtt_prefix = os.getenv("ATT_MQTT_USER_PREFIX", "verhaert").strip()
        self.backfill_days = int(os.getenv("ATT_BACKFILL_DAYS", "7"))
        self.interval_s = int(os.getenv("ATT_OBSERVATION_INTERVAL_S", "60"))
        # Format of what the real device sends now: v2 = protocol v2 (decoded), demo_sketch = stored raw only
        self.payload_format = os.getenv("ATT_PAYLOAD_FORMAT", "v2").strip()
        if self.payload_format not in PAYLOAD_FORMATS:
            sys.exit(f"ATT_PAYLOAD_FORMAT must be one of {PAYLOAD_FORMATS}")
        if not self.device_id:
            sys.exit("ATT_DEVICE_ID is missing in .env")
        if need_token and (not self.token or not self.token.isascii() or " " in self.token):
            sys.exit("ATT_TOKEN in .env is missing or not a real token (paste the Device Token)")

    @property
    def base_url(self) -> str:
        return f"https://{self.host}"

    @property
    def mqtt_username(self) -> str:
        # Verhaert web app uses "verhaert:<token>" (docs: "maker:<token>" on Maker).
        return self.token if ":" in self.token else f"{self.mqtt_prefix}:{self.token}"


class AttApi:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.s = requests.Session()
        self.s.headers["Authorization"] = f"Bearer {cfg.token}"

    def _get(self, path: str, **params):
        r = self.s.get(self.cfg.base_url + path, params=params or None, timeout=30)
        if r.status_code in (401, 403):
            raise SystemExit(f"HTTP {r.status_code} on {path}: token rejected / no access")
        r.raise_for_status()
        return r.json()

    def assets(self) -> list[dict]:
        return self._get(f"/device/{self.cfg.device_id}/assets")

    def kineis_device_id(self) -> str | None:
        """'Kineis Device ID' configured in AllThingsTalk: GET /device/{id} -> networks[kineis].data.id.
        This is the only Kineis field the platform exposes to a device token."""
        for n in self._get(f"/device/{self.cfg.device_id}").get("networks") or []:
            if n.get("networkId") == "kineis":
                v = (n.get("data") or {}).get("id")
                return str(v) if v not in (None, "") else None
        return None

    def states(self, asset_id: str, frm: str, to: str):
        """Yield {"at","data"} rows from GET /asset/{id}/states, following pages."""
        page = 0
        while True:
            body = self._get(f"/asset/{asset_id}/states", **{"from": frm, "to": to, "page": page})
            rows = body.get("data") or []
            yield from rows
            if not rows or not (body.get("links") or {}).get("next"):
                return
            page += 1


# ---------- Kineis message -> payload + metadata ----------

PAYLOAD_KEYS = ("payload", "data", "raw", "hex", "user_data", "raw_data")
META_ALIASES = {  # db column: accepted keys (after snake_case)
    "kineis_device_id": ("device_id", "kineis_device_id", "dev_id"),
    "message_date_utc": ("message_date_utc", "message_date", "msg_date", "date_utc"),
    "message_uid": ("message_uid", "msg_uid", "uid"),
    "satellite": ("satellite", "sat"),
    "signal_level": ("signal_level", "level", "rssi"),
    "snr": ("snr",),
    "frequency": ("frequency", "freq"),
    "modulation": ("modulation",),
    "crc_ok": ("crc_ok", "crc"),
    "message_counter": ("message_counter", "counter"),
}
DOPPLER_KEYS = ("doppler_position", "doppler", "position", "location")
DOPPLER_ALIASES = {
    "doppler_date_utc": ("date_utc", "date"),
    "lat": ("latitude", "lat"),
    "lon": ("longitude", "lon", "lng"),
    "altitude": ("altitude", "alt"),
    "error_radius": ("error_radius",),
    "location_class": ("location_class",),
    "number_of_messages": ("number_of_messages",),
}


def _snake(k: str) -> str:
    return re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", k).lower()


def _pick(d: dict, keys):
    for k in keys:
        if d.get(k) not in (None, ""):
            return d[k]
    return None


def split_message(value):
    """Asset value -> (payload or None, metadata dict). Accepts a bare payload or an object."""
    if not isinstance(value, dict):
        return value, {}
    d = {_snake(k): v for k, v in value.items()}
    meta = {col: _pick(d, keys) for col, keys in META_ALIASES.items()}
    dop = next((d[k] for k in DOPPLER_KEYS if isinstance(d.get(k), dict)), None)
    dop = {_snake(k): v for k, v in dop.items()} if dop else d  # nested object or flat keys
    meta.update({col: _pick(dop, keys) for col, keys in DOPPLER_ALIASES.items()})
    if isinstance(meta["crc_ok"], bool):
        meta["crc_ok"] = int(meta["crc_ok"])
    return _pick(d, PAYLOAD_KEYS), meta


class Collector:
    def __init__(self, cfg: Config, db: DB, kineis_device_id: str | None = None):
        self.cfg, self.db = cfg, db
        self.kineis_device_id = kineis_device_id

    def handle(self, asset: str, msg: dict, source: str, simulated: bool = False) -> str:
        fmt = "v2" if simulated else self.cfg.payload_format
        raw_id = self.db.insert_raw(self.cfg.device_id, asset, msg, msg.get("at"), source, simulated, fmt)
        if raw_id is None:
            return "duplicate"
        return self.process(raw_id, asset, msg, simulated, fmt)

    def process(self, raw_id: int, asset: str, msg: dict, simulated: bool, payload_format: str = "v2") -> str:
        if payload_format != "v2":
            return f"raw-only-{payload_format}"  # kept in raw_messages, never decoded as protocol v2
        value = msg["value"] if "value" in msg else msg.get("data")
        payload, meta = split_message(value)
        if not simulated and not meta.get("kineis_device_id"):
            meta["kineis_device_id"] = self.kineis_device_id
        if not isinstance(payload, (str, list)):
            return "raw-only"  # e.g. the current Boolean "data" asset
        try:
            codes = decoder.decode_payload(payload)
        except decoder.DecodeError as e:
            log.debug("asset %s: not a payload (%s)", asset, e)
            return "raw-only"
        msg_date = parse_ts(meta.get("message_date_utc") or msg.get("at") or utcnow())
        start = decoder.resolve_start_time(codes["start_time_ms"], msg_date)
        phys = decoder.to_physical(codes, self.cfg.interval_s)
        for imp in phys["impulses"]:
            imp["peak_time_utc"] = iso(start + timedelta(milliseconds=imp["peak_offset_ms"]))
        if meta.get("doppler_date_utc"):
            meta["doppler_date_utc"] = normalize_ts(meta["doppler_date_utc"])
        obs = {
            **meta,
            "raw_message_id": raw_id, "device_id": self.cfg.device_id, "simulated": int(simulated),
            "payload_hex": decoder.to_bytes(payload).hex(),
            "message_date_utc": iso(msg_date),
            "start_time_ms": codes["start_time_ms"],
            "start_time_utc": iso(start),
            "end_time_utc": iso(start + timedelta(seconds=self.cfg.interval_s)),
            "interval_s": self.cfg.interval_s,
            "sensor_type": codes["sensor_type"], "sensor_type_name": codes["sensor_type_name"],
            "template_id": codes.get("template_id"), "template_data_hex": codes.get("template_data"),
            "decoded_json": json.dumps(codes),
            "warnings": json.dumps(codes["warnings"]) if codes["warnings"] else None,
            "created_at": utcnow(),
        }
        for w in codes["warnings"]:
            log.warning("asset %s: %s", asset, w)
        if self.db.insert_observation(obs, phys["acoustic"], phys["impulses"]) is None:
            return "duplicate-observation"
        log.info("observation %s %s/%s start %s pos %s,%s", asset, codes["sensor_type_name"],
                 codes.get("impulse_type_name", "-"), obs["start_time_utc"], obs.get("lat"), obs.get("lon"))
        return "observation"

    def reprocess(self):
        self.db.clear_derived()
        stats: dict[str, int] = {}
        for raw_id, asset, raw_json, _ts, sim, fmt in self.db.raw_rows():
            msg = json.loads(raw_json) if isinstance(raw_json, str) else raw_json
            st = self.process(raw_id, asset, msg, bool(sim), fmt)
            stats[st] = stats.get(st, 0) + 1
        print("reprocess:", stats)

    def backfill(self, api: AttApi, assets: list[dict], days: int | None = None):
        now = datetime.now(timezone.utc)
        to = iso(now)
        for a in assets:
            last = self.db.last_ts(self.cfg.device_id, a["name"])
            if last and days is None:
                frm = parse_ts(last) - timedelta(minutes=1)
            else:
                frm = now - timedelta(days=days or self.cfg.backfill_days)
            stats: dict[str, int] = {}
            try:
                for row in api.states(a["id"], iso(frm), to):
                    st = self.handle(a["name"], row, "http")
                    stats[st] = stats.get(st, 0) + 1
            except requests.HTTPError as e:
                log.error("backfill %s failed: %s", a["name"], e)
                continue
            log.info("backfill %s: %s", a["name"], stats or "no data")


def run_mqtt(cfg: Config, collector: Collector, api: AttApi, assets: list[dict]):
    import paho.mqtt.client as mqtt

    names = [a["name"] for a in assets]
    topics = [f"device/{cfg.device_id}/asset/{n}/feed" for n in names]
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"cassini-{uuid.uuid4().hex[:8]}", clean_session=True)
    client.username_pw_set(cfg.mqtt_username, uuid.uuid4().hex[:8])  # password is not checked
    if cfg.mqtt_port != 1883:
        client.tls_set(cert_reqs=ssl.CERT_REQUIRED)
    client.reconnect_delay_set(min_delay=1, max_delay=60)
    first = {"done": False}

    def on_connect(c, userdata, flags, rc, props=None):
        if rc.is_failure:
            log.error("MQTT connect failed: %s", rc)
            return
        log.info("MQTT connected to %s:%s, subscribing %s", cfg.mqtt_host, cfg.mqtt_port, names)
        c.subscribe([(t, 1) for t in topics])
        if first["done"]:  # reconnect: fill the gap over HTTP in the background
            threading.Thread(target=collector.backfill, args=(api, assets), daemon=True).start()
        first["done"] = True

    def on_disconnect(c, userdata, flags, rc, props=None):
        log.warning("MQTT disconnected (%s), will reconnect", rc)

    def on_message(c, userdata, m):
        try:
            asset = m.topic.split("/")[3]
            msg = json.loads(m.payload.decode("utf-8"))
            if not isinstance(msg, dict):
                msg = {"value": msg}
            collector.handle(asset, msg, "mqtt")
        except Exception:
            log.exception("bad message on %s: %r", m.topic, m.payload[:200])

    client.on_connect, client.on_disconnect, client.on_message = on_connect, on_disconnect, on_message
    client.connect_async(cfg.mqtt_host, cfg.mqtt_port, keepalive=15)
    client.loop_forever(retry_first_connection=True)


def cmd_assets(cfg):
    for a in AttApi(cfg).assets():
        prof = a.get("profile") or {}
        print(f"{a['name']:<20} id={a['id']:<26} is={a.get('is'):<9} type={prof.get('type')}")


def mock_codes(interval_s: int) -> dict:
    """Random but protocol-valid acoustic payload codes."""
    r = random.randint
    max_off = min(4094, interval_s * 1000 // decoder.offset_step_ms(interval_s))
    lo = r(0, 40); mid = r(0, 63 - lo)
    c = {"sensor_type": 0, "clipping": int(random.random() < 0.1),
         "slow_start_level": r(10, 80), "slow_end_level": r(10, 80), "slow_peak_level": r(80, 255),
         "slow_peak_offset": r(0, max_off),
         "slow_width_left": random.choice([r(5, 300), decoder.WIDTH_UNDEFINED]),
         "slow_width_right": random.choice([r(5, 300), decoder.WIDTH_UNDEFINED]),
         "slow_low_share": lo, "slow_mid_share": mid, "impulse_type": r(0, 3)}
    it = c["impulse_type"]
    if it == 1:
        lo2 = r(0, 63); c.update(imp_peak_offset=r(0, max_off), imp_peak_level=r(100, 255), imp_duration=r(1, 255),
                                 imp_attack_time=r(0, 127), imp_decay_time=r(0, 127),
                                 imp_dominant_frequency=r(0, 63), imp_low_share=lo2, imp_mid_share=r(0, 63 - lo2))
    elif it == 2:
        o1 = r(0, max_off - 1)
        c.update(imp_peak_offset_1=o1, imp_peak_level_1=r(100, 255), imp_dominant_frequency_1=r(0, 63),
                 imp_duration_1=r(0, 7), imp_peak_offset_2=r(o1 + 1, max_off), imp_peak_level_2=r(100, 255),
                 imp_dominant_frequency_2=r(0, 63), imp_duration_2=r(0, 7), imp_extra_count=r(0, 3))
    elif it == 3:
        c.update(imp_first_peak_offset=r(0, 500), imp_mean_period=r(10, 400), imp_impulse_count=r(2, 255),
                 imp_mean_peak_level=r(80, 255), imp_period_jitter=r(0, 255), imp_mean_duration=r(1, 63),
                 imp_dominant_frequency=r(1, 63))
    return c


def cmd_mock(cfg, count: int, every: float):
    col = Collector(cfg, DB())
    lat0, lon0 = 50.85, 4.35  # around Brussels; change to your demo region
    i = 0
    while count <= 0 or i < count:
        now = datetime.now(timezone.utc)
        received = now if every else now - timedelta(seconds=random.randint(0, 7 * 86400))
        start = received - timedelta(seconds=cfg.interval_s + random.randint(60, 2400))  # satellite delay
        codes = mock_codes(cfg.interval_s)
        codes["start_time_ms"] = (start.minute * 60 + start.second) * 1000 + start.microsecond // 1000
        value = {
            "payload": decoder.encode_payload(codes).hex(),
            "messageDateUtc": iso(received), "messageUid": uuid.uuid4().hex, "satellite": f"SIM-{random.randint(1, 5)}",
            "signalLevel": round(random.uniform(-135, -110), 1), "snr": round(random.uniform(2, 20), 1),
            "frequency": round(401.65e6 + random.uniform(-15e3, 15e3)), "modulation": "SIM", "crcOk": True,
            "messageCounter": i,
            "dopplerPosition": {"dateUtc": iso(received), "latitude": round(lat0 + random.uniform(-0.3, 0.3), 5),
                                "longitude": round(lon0 + random.uniform(-0.5, 0.5), 5), "altitude": 0,
                                "errorRadius": random.choice([250, 500, 1500, 5000]),
                                "locationClass": random.choice(["1", "2", "3"]), "numberOfMessages": random.randint(2, 6)},
        }
        col.handle("mock", {"at": iso(received), "value": value}, "mock", simulated=True)
        i += 1
        if every:
            time.sleep(every)
    print(f"mock: {i} simulated observations written to PostgreSQL")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("assets")
    b = sub.add_parser("backfill"); b.add_argument("--days", type=int)
    sub.add_parser("run")
    sub.add_parser("reprocess")
    mf = sub.add_parser("mark-format", help="re-tag real messages (v2 | demo_sketch) and reprocess")
    mf.add_argument("format", choices=PAYLOAD_FORMATS)
    mf.add_argument("--since", help="platform_ts >= this ISO time (default: all)")
    mf.add_argument("--until", help="platform_ts <= this ISO time (default: all)")
    m = sub.add_parser("mock")
    m.add_argument("--count", type=int, default=50, help="0 = forever")
    m.add_argument("--every", type=float, default=0, help="seconds between observations (live demo)")
    args = p.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("urllib3").setLevel(logging.WARNING)

    if args.cmd == "mock":
        return cmd_mock(Config(need_token=False), args.count, args.every)
    if args.cmd in ("reprocess", "mark-format"):
        cfg = Config(need_token=False)
        db = DB()
        if args.cmd == "mark-format":
            n = db.set_payload_format(args.format, args.since, args.until)
            print(f"mark-format: {n} real messages set to {args.format}")
        kid = None
        if cfg.token:  # optional: fill kineis_device_id for real messages
            try:
                kid = AttApi(cfg).kineis_device_id()
            except (requests.RequestException, SystemExit) as e:
                log.warning("could not read Kineis Device ID: %s", e)
        return Collector(cfg, db, kid).reprocess()
    cfg = Config()
    if args.cmd == "assets":
        return cmd_assets(cfg)
    api = AttApi(cfg)
    assets = api.assets()
    kid = api.kineis_device_id()
    log.info("Kineis Device ID from platform: %s; payload format of real messages: %s", kid, cfg.payload_format)
    col = Collector(cfg, DB(), kid)
    col.backfill(api, assets, args.days if args.cmd == "backfill" else None)
    if args.cmd == "run":
        while True:  # loop_forever handles reconnects; this guards against unexpected exits
            try:
                run_mqtt(cfg, col, api, assets)
            except KeyboardInterrupt:
                break
            except Exception:
                log.exception("MQTT loop crashed, restarting in 10 s")
                time.sleep(10)


if __name__ == "__main__":
    main()
