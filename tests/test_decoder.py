import base64
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import decoder  # noqa: E402
from att_client import split_message  # noqa: E402


def bits_to_bytes(fields):
    """Independent reference encoder: concatenate MSB-first bit strings."""
    s = "".join(format(v, f"0{n}b") for v, n in fields)
    assert len(s) == 160
    return int(s, 2).to_bytes(20, "big")


# acoustic, single impulse; values chosen per field
SINGLE = bits_to_bytes([
    (754_321, 22), (0, 3),               # start_time_ms, sensor_type acoustic
    (1, 1),                              # clipping
    (20, 8), (30, 8), (200, 8),          # slow start/end/peak level
    (1000, 12), (4095, 12), (50, 12),    # peak_offset, width_left (undefined), width_right
    (10, 6), (20, 6),                    # low, mid share
    (1, 2),                              # impulse_type single
    (2000, 12), (250, 8), (100, 8),      # peak_offset, peak_level, duration
    (127, 7), (3, 7), (16, 6),           # attack, decay, dominant_frequency
    (40, 6), (23, 6),                    # low, mid share
])


@pytest.mark.parametrize("st,it", [(0, 0), (0, 1), (0, 2), (0, 3), (1, None), (2, None)])
def test_layout_covers_160_bits_without_gaps(st, it):
    pos = 0
    for name, start, length in decoder.layout(st, it):
        assert start == pos, f"gap/overlap before {name}"
        pos += length
    assert pos == 160


def test_single_known_vector():
    c = decoder.decode_payload(SINGLE)
    assert c["start_time_ms"] == 754_321 and c["sensor_type_name"] == "acoustic"
    assert (c["clipping"], c["slow_start_level"], c["slow_end_level"], c["slow_peak_level"]) == (1, 20, 30, 200)
    assert (c["slow_peak_offset"], c["slow_width_left"], c["slow_width_right"]) == (1000, 4095, 50)
    assert c["impulse_type_name"] == "single"
    assert (c["imp_peak_offset"], c["imp_peak_level"], c["imp_duration"]) == (2000, 250, 100)
    assert (c["imp_attack_time"], c["imp_decay_time"], c["imp_dominant_frequency"]) == (127, 3, 16)
    assert (c["imp_low_share"], c["imp_mid_share"]) == (40, 23)
    assert c["warnings"] == []


def test_single_physical_units():
    p = decoder.to_physical(decoder.decode_payload(SINGLE), interval_s=60)
    a, (imp,) = p["acoustic"], p["impulses"]
    assert a["peak_offset_ms"] == 16_000 and a["width_left_ms"] is None and a["width_right_ms"] == 800
    assert a["high_share"] == 33
    assert imp["peak_offset_ms"] == 32_000 and imp["duration_ms"] == 1600
    assert imp["attack_ms"] == 2032 and imp["decay_ms"] == 48
    assert imp["dominant_freq_hz"] == 1000.0 and imp["high_share"] == 0


def test_offset_step_for_180s():
    p = decoder.to_physical(decoder.decode_payload(SINGLE), interval_s=180)
    assert p["acoustic"]["peak_offset_ms"] == 48_000


def test_dual():
    raw = decoder.encode_payload({"sensor_type": 0, "impulse_type": 2, "start_time_ms": 5,
                                  "imp_peak_offset_1": 10, "imp_peak_level_1": 99, "imp_dominant_frequency_1": 0,
                                  "imp_duration_1": 0, "imp_peak_offset_2": 4095, "imp_peak_level_2": 255,
                                  "imp_dominant_frequency_2": 63, "imp_duration_2": 7, "imp_extra_count": 3})
    p = decoder.to_physical(decoder.decode_payload(raw), 60)
    i1, i2 = p["impulses"]
    assert (i1["duration_max_ms"], i1["dominant_freq_hz"]) == (16, None)
    assert (i2["duration_max_ms"], i2["dominant_freq_hz"], i2["peak_offset_ms"]) == (None, 3937.5, 4095 * 16)
    assert p["acoustic"]["dual_extra_count"] == 3


def test_periodic_and_none():
    raw = decoder.encode_payload({"sensor_type": 0, "impulse_type": 3, "imp_first_peak_offset": 1,
                                  "imp_mean_period": 25, "imp_impulse_count": 40, "imp_mean_duration": 2,
                                  "imp_dominant_frequency": 8, "imp_period_jitter": 7})
    a = decoder.to_physical(decoder.decode_payload(raw), 60)["acoustic"]
    assert (a["periodic_mean_period_ms"], a["periodic_impulse_count"], a["periodic_mean_duration_ms"]) == (400, 40, 32)
    assert (a["periodic_dominant_freq_hz"], a["periodic_period_jitter"]) == (500.0, 7)
    none = decoder.decode_payload(decoder.encode_payload({"sensor_type": 0, "impulse_type": 0}))
    assert none["impulse_type_name"] == "none" and decoder.to_physical(none, 60)["impulses"] == []


def test_roundtrip_and_input_forms():
    expected = decoder.decode_payload(SINGLE)
    assert decoder.encode_payload(expected) == SINGLE
    for form in (SINGLE.hex(), SINGLE.hex().upper(), "0x" + SINGLE.hex(), base64.b64encode(SINGLE).decode(), list(SINGLE)):
        assert decoder.decode_payload(form) == expected


def test_kim1_zero_padding_to_23_bytes():
    expected = decoder.decode_payload(SINGLE)
    assert decoder.decode_payload(SINGLE + b"\x00" * 3) == expected
    assert decoder.decode_payload((SINGLE + b"\x00" * 3).hex()) == expected
    w = decoder.decode_payload(SINGLE + b"\x00\x00\x01")["warnings"]
    assert any("not zero" in x for x in w)
    with pytest.raises(decoder.DecodeError):
        decoder.decode_payload(SINGLE + b"\x00" * 4)


def test_template_sensor():
    raw = decoder.encode_payload({"sensor_type": 2, "template_id": 9, "template_data": (1 << 131) - 1})
    c = decoder.decode_payload(raw)
    assert c["sensor_type_name"] == "gnss" and c["template_id"] == 9 and c["template_data"] == "7" + "f" * 32
    assert decoder.to_physical(c, 60) == {"acoustic": None, "impulses": []}


def test_warnings():
    raw = bytearray(decoder.encode_payload({"sensor_type": 0, "impulse_type": 0, "slow_low_share": 40, "slow_mid_share": 40}))
    raw[-1] = 1  # reserved bit
    w = decoder.decode_payload(bytes(raw))["warnings"]
    assert any("low_share" in x for x in w) and any("reserved" in x for x in w)
    over = decoder.encode_payload({"sensor_type": 5, "start_time_ms": 4_000_000})
    w = decoder.decode_payload(over)["warnings"]
    assert any("start_time_ms" in x for x in w) and any("reserved sensor_type" in x for x in w)


def test_errors():
    with pytest.raises(decoder.DecodeError):
        decoder.decode_payload("0102")
    with pytest.raises(decoder.DecodeError):
        decoder.decode_payload(True)
    with pytest.raises(ValueError):
        decoder.encode_payload({"sensor_type": 0, "impulse_type": 0, "slow_peak_level": 256})


def utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


def test_resolve_start_time():
    # received 10:05, interval started 10:03:20 -> same hour
    assert decoder.resolve_start_time(200_000, utc(2026, 11, 28, 10, 5)) == utc(2026, 11, 28, 10, 3, 20)
    # received 10:05, start code 59:30 -> previous hour
    assert decoder.resolve_start_time(3_570_000, utc(2026, 11, 28, 10, 5)) == utc(2026, 11, 28, 9, 59, 30)


def test_split_message():
    payload, meta = split_message({"payload": "ab" * 20, "messageDateUtc": "2026-11-28T10:00:00Z",
                                   "crcOk": True, "dopplerPosition": {"latitude": 1.5, "longitude": 2.5,
                                                                      "errorRadius": 250}})
    assert payload == "ab" * 20 and meta["crc_ok"] == 1 and meta["message_date_utc"] == "2026-11-28T10:00:00Z"
    assert (meta["lat"], meta["lon"], meta["error_radius"]) == (1.5, 2.5, 250)
    assert split_message("abcd") == ("abcd", {})
