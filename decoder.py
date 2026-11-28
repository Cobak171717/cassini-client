"""Decoder for the MVP Kineis payload (protocol_mvp_tree_bits_kineis_v2).

160 bits / 20 bytes, bit 0 = MSB of byte 0 ("MSB first", not final yet).
Pure functions, no I/O. Two steps:
    decode_payload(bytes)            -> flat dict of raw integer codes
    to_physical(codes, interval_s)   -> rows in ms / Hz for the database
"""
from __future__ import annotations

import base64
import binascii
import re
from datetime import datetime, timedelta, timezone

PAYLOAD_BITS = 160
PAYLOAD_LEN = PAYLOAD_BITS // 8  # 20
# KIM1 only sends 3, 7, 11, 15, 19, 23 (, 27, 31 raw) bytes and zero-pads to the next length,
# so 20 bytes arrive as 23 (KIM1 Integration Manual v2.3, section 4.2).
WIRE_LEN = 23

# (name, first_bit, length)
HEADER = [("start_time_ms", 0, 22), ("sensor_type", 22, 3)]
SENSOR_TYPES = {0: "acoustic", 1: "radiation", 2: "gnss", 3: "reserved", 4: "reserved",
                5: "reserved", 6: "reserved", 7: "reserved"}

ACOUSTIC = [
    ("clipping", 25, 1),
    ("slow_start_level", 26, 8),
    ("slow_end_level", 34, 8),
    ("slow_peak_level", 42, 8),
    ("slow_peak_offset", 50, 12),
    ("slow_width_left", 62, 12),
    ("slow_width_right", 74, 12),
    ("slow_low_share", 86, 6),
    ("slow_mid_share", 92, 6),
    ("impulse_type", 98, 2),
]
IMPULSE_TYPES = {0: "none", 1: "single", 2: "dual", 3: "periodic"}
IMPULSE = {
    0: [("imp_reserved", 100, 60)],
    1: [("imp_peak_offset", 100, 12), ("imp_peak_level", 112, 8), ("imp_duration", 120, 8),
        ("imp_attack_time", 128, 7), ("imp_decay_time", 135, 7), ("imp_dominant_frequency", 142, 6),
        ("imp_low_share", 148, 6), ("imp_mid_share", 154, 6)],
    2: [("imp_peak_offset_1", 100, 12), ("imp_peak_level_1", 112, 8), ("imp_dominant_frequency_1", 120, 6),
        ("imp_duration_1", 126, 3), ("imp_peak_offset_2", 129, 12), ("imp_peak_level_2", 141, 8),
        ("imp_dominant_frequency_2", 149, 6), ("imp_duration_2", 155, 3), ("imp_extra_count", 158, 2)],
    3: [("imp_first_peak_offset", 100, 12), ("imp_mean_period", 112, 12), ("imp_impulse_count", 124, 8),
        ("imp_mean_peak_level", 132, 8), ("imp_period_jitter", 140, 8), ("imp_mean_duration", 148, 6),
        ("imp_dominant_frequency", 154, 6)],
}
TEMPLATE = [("template_id", 25, 4), ("template_data", 29, 131)]  # radiation / gnss, TBD

# encoding constants
MAX_START_MS = 3_599_999
WIDTH_UNDEFINED = 4095
STEP_MS = 16                 # single/periodic durations, attack, decay, mean_period
FREQ_STEP_HZ = 62.5
SHARE_MAX = 63
DUAL_DURATION_MAX_MS = {0: 16, 1: 32, 2: 64, 3: 128, 4: 256, 5: 512, 6: 1024, 7: None}  # 7 = >1024


def offset_step_ms(interval_s: int) -> int:
    """Resolution of offsets/widths: 16 ms/code for 15 s and 60 s, 48 ms/code for 180 s."""
    return 48 if interval_s >= 180 else 16


def layout(sensor_type: int, impulse_type: int | None = None) -> list[tuple[str, int, int]]:
    if sensor_type == 0:
        return HEADER + ACOUSTIC + IMPULSE[impulse_type if impulse_type is not None else 0]
    if sensor_type in (1, 2):
        return HEADER + TEMPLATE
    return list(HEADER)


class DecodeError(ValueError):
    pass


_HEX_RE = re.compile(r"^[0-9a-fA-F]+$")


def to_bytes(value) -> bytes:
    """Accept bytes, list of ints, hex string (spaces/0x allowed) or base64."""
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if isinstance(value, list) and all(isinstance(b, int) and 0 <= b <= 255 for b in value):
        return bytes(value)
    if isinstance(value, str):
        s = value.strip()
        h = (s[2:] if s.lower().startswith("0x") else s).replace(" ", "").replace(":", "")
        is_hex = bool(h) and len(h) % 2 == 0 and bool(_HEX_RE.match(h))
        if is_hex and PAYLOAD_LEN * 2 <= len(h) <= WIRE_LEN * 2:
            return bytes.fromhex(h)
        try:
            data = base64.b64decode(s, validate=True)
            if PAYLOAD_LEN <= len(data) <= WIRE_LEN:
                return data
        except (binascii.Error, ValueError):
            pass
        if is_hex:
            return bytes.fromhex(h)  # wrong length; reported by decode_payload
    raise DecodeError(f"cannot interpret value as bytes: {type(value).__name__}")


def _get(n: int, start: int, length: int) -> int:
    return (n >> (PAYLOAD_BITS - start - length)) & ((1 << length) - 1)


def decode_payload(value) -> dict:
    """Unpack 160 bits into raw integer codes. Adds 'warnings' (list of str)."""
    data = to_bytes(value)
    if not PAYLOAD_LEN <= len(data) <= WIRE_LEN:
        raise DecodeError(f"expected {PAYLOAD_LEN}..{WIRE_LEN} bytes, got {len(data)}")
    data, kim_padding = data[:PAYLOAD_LEN], data[PAYLOAD_LEN:]
    n = int.from_bytes(data, "big")
    sensor_type = _get(n, 22, 3)
    impulse_type = _get(n, 98, 2) if sensor_type == 0 else None
    codes = {name: _get(n, s, l) for name, s, l in layout(sensor_type, impulse_type)}
    codes["sensor_type_name"] = SENSOR_TYPES[sensor_type]
    if impulse_type is not None:
        codes["impulse_type_name"] = IMPULSE_TYPES[impulse_type]
    if "template_data" in codes:
        codes["template_data"] = format(codes["template_data"], "033x")  # 131 bits as hex
    w = []
    if any(kim_padding):
        w.append(f"bytes after the first {PAYLOAD_LEN} are not zero: {kim_padding.hex()}")
    if codes["start_time_ms"] > MAX_START_MS:
        w.append(f"start_time_ms {codes['start_time_ms']} > {MAX_START_MS}")
    if sensor_type >= 3:
        w.append(f"reserved sensor_type {sensor_type}")
    if codes.get("imp_reserved"):
        w.append("impulse_type none but reserved bits are not zero")
    for p in ("slow_", "imp_"):
        lo, mid = codes.get(p + "low_share"), codes.get(p + "mid_share")
        if lo is not None and mid is not None and lo + mid > SHARE_MAX:
            w.append(f"{p}low_share+mid_share = {lo + mid} > {SHARE_MAX}")
    codes["warnings"] = w
    return codes


def encode_payload(codes: dict) -> bytes:
    """Inverse of decode_payload (mock mode, tests, firmware reference)."""
    st = codes["sensor_type"]
    n = 0
    for name, s, l in layout(st, codes.get("impulse_type") if st == 0 else None):
        v = codes.get(name, 0)
        if name == "template_data" and isinstance(v, str):
            v = int(v, 16)
        if not 0 <= v < (1 << l):
            raise ValueError(f"{name}={v} does not fit in {l} bits")
        n |= v << (PAYLOAD_BITS - s - l)
    return n.to_bytes(PAYLOAD_LEN, "big")


# ---------- physical units ----------

def resolve_start_time(start_time_ms: int, reference: datetime) -> datetime:
    """start_time_ms counts from the start of a UTC hour. The interval starts before the
    message is received (reference), so take the latest such moment <= reference.
    Ambiguous if the delivery delay exceeds one hour."""
    ref = reference.astimezone(timezone.utc)
    t = ref.replace(minute=0, second=0, microsecond=0) + timedelta(milliseconds=start_time_ms)
    return t - timedelta(hours=1) if t > ref else t


def _freq(code):
    return code * FREQ_STEP_HZ if code else None  # 0 = not determined


def _high(lo, mid):
    return SHARE_MAX - lo - mid if lo + mid <= SHARE_MAX else None


def to_physical(codes: dict, interval_s: int) -> dict:
    """Returns {"acoustic": row | None, "impulses": [rows]} in ms / Hz.
    Levels and shares stay as raw codes (level_scale TBD; shares are 0..63)."""
    if codes["sensor_type"] != 0:
        return {"acoustic": None, "impulses": []}
    off = offset_step_ms(interval_s)
    c = codes
    width = lambda v: None if v == WIDTH_UNDEFINED else v * off  # noqa: E731
    a = {
        "clipping": c["clipping"],
        "start_level": c["slow_start_level"],
        "end_level": c["slow_end_level"],
        "peak_level": c["slow_peak_level"],
        "peak_offset_ms": c["slow_peak_offset"] * off,
        "width_left_ms": width(c["slow_width_left"]),
        "width_right_ms": width(c["slow_width_right"]),
        "low_share": c["slow_low_share"],
        "mid_share": c["slow_mid_share"],
        "high_share": _high(c["slow_low_share"], c["slow_mid_share"]),
        "impulse_type": c["impulse_type"],
        "impulse_type_name": c["impulse_type_name"],
        "dual_extra_count": None,
        "periodic_first_peak_offset_ms": None, "periodic_mean_period_ms": None,
        "periodic_impulse_count": None, "periodic_mean_peak_level": None,
        "periodic_period_jitter": None, "periodic_mean_duration_ms": None,
        "periodic_dominant_freq_hz": None,
    }
    imps = []
    it = c["impulse_type"]
    if it == 1:
        imps.append({
            "idx": 1, "peak_offset_ms": c["imp_peak_offset"] * off, "peak_level": c["imp_peak_level"],
            "duration_ms": c["imp_duration"] * STEP_MS, "duration_max_ms": None,
            "attack_ms": c["imp_attack_time"] * STEP_MS, "decay_ms": c["imp_decay_time"] * STEP_MS,
            "dominant_freq_hz": _freq(c["imp_dominant_frequency"]),
            "low_share": c["imp_low_share"], "mid_share": c["imp_mid_share"],
            "high_share": _high(c["imp_low_share"], c["imp_mid_share"]),
        })
    elif it == 2:
        for i in (1, 2):
            code = c[f"imp_duration_{i}"]
            imps.append({
                "idx": i, "peak_offset_ms": c[f"imp_peak_offset_{i}"] * off,
                "peak_level": c[f"imp_peak_level_{i}"],
                "duration_ms": None, "duration_max_ms": DUAL_DURATION_MAX_MS[code],  # None = >1024
                "attack_ms": None, "decay_ms": None,
                "dominant_freq_hz": _freq(c[f"imp_dominant_frequency_{i}"]),
                "low_share": None, "mid_share": None, "high_share": None,
            })
        a["dual_extra_count"] = c["imp_extra_count"]  # 3 = three or more
    elif it == 3:
        a.update({
            "periodic_first_peak_offset_ms": c["imp_first_peak_offset"] * off,
            "periodic_mean_period_ms": c["imp_mean_period"] * STEP_MS,
            "periodic_impulse_count": c["imp_impulse_count"],
            "periodic_mean_peak_level": c["imp_mean_peak_level"],
            "periodic_period_jitter": c["imp_period_jitter"],  # scale TBD, raw code
            "periodic_mean_duration_ms": c["imp_mean_duration"] * STEP_MS,
            "periodic_dominant_freq_hz": _freq(c["imp_dominant_frequency"]),
        })
    return {"acoustic": a, "impulses": imps}
