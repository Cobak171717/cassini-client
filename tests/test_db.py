"""PostgreSQL tests. Each run uses its own throw-away schema test_<random>, dropped at the end,
so working data in the main schema is never touched. Skipped if PostgreSQL is unreachable."""
import sys
import uuid
from pathlib import Path

import pytest
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
load_dotenv(Path(__file__).resolve().parents[1] / ".env")

import psycopg  # noqa: E402
from psycopg import sql  # noqa: E402

import decoder  # noqa: E402
from att_client import Collector, Config, mock_codes  # noqa: E402
from db import DB  # noqa: E402


@pytest.fixture
def db():
    schema = f"test_{uuid.uuid4().hex[:10]}"
    try:
        d = DB(schema=schema, read_role="")
    except psycopg.OperationalError as e:
        pytest.skip(f"PostgreSQL not reachable: {e}")
    yield d
    with psycopg.connect(autocommit=True) as c:
        c.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
    d.close()


def test_uses_isolated_schema(db):
    assert db.schema.startswith("test_")
    assert db.conn.execute("SELECT current_schema()").fetchone()[0] == db.schema


def test_raw_dedup(db):
    a = db.insert_raw("dev", "payload", {"at": "2026-11-28T10:00:00Z", "value": "00"}, "2026-11-28T10:00:00Z", "mqtt")
    # same message via HTTP with a different timestamp format -> duplicate
    b = db.insert_raw("dev", "payload", {"at": "2026-11-28T10:00:00", "data": "00"}, "2026-11-28T10:00:00+00:00", "http")
    assert a is not None and b is None
    assert db.counts()["raw_messages"] == 1


def _msg(codes, at="2026-11-28T10:05:00Z"):
    return {"at": at, "value": {"payload": decoder.encode_payload(codes).hex(), "crcOk": True,
                                "dopplerPosition": {"latitude": 50.1, "longitude": 4.2}}}


def test_pipeline_dedup_reprocess_view(db):
    cfg = Config(need_token=False)
    col = Collector(cfg, db)
    codes = mock_codes(60)
    codes.update(sensor_type=0, impulse_type=2, start_time_ms=200_000, imp_peak_offset_1=1,
                 imp_peak_offset_2=2, imp_duration_1=0, imp_duration_2=7)
    assert col.handle("payload", _msg(codes), "mqtt") == "observation"
    assert col.handle("payload", _msg(codes), "mqtt") == "duplicate"
    # same payload delivered again with a new platform timestamp in the same hour -> one observation
    assert col.handle("payload", _msg(codes, "2026-11-28T10:06:00Z"), "http") == "duplicate-observation"
    assert db.counts() == {"raw_messages": 2, "observations": 1, "acoustic": 1, "impulses": 2}

    row = db.conn.execute("SELECT v.simulated, o.crc_ok, v.lat, v.start_time_utc, v.impulse_rows "
                          "FROM v_acoustic v JOIN observations o ON o.id = v.id").fetchone()
    assert row[0] is False and row[1] is True and row[2] == 50.1 and row[4] == 2
    assert row[3].isoformat() == "2026-11-28T10:03:20+00:00"

    col.reprocess()
    assert db.counts() == {"raw_messages": 2, "observations": 1, "acoustic": 1, "impulses": 2}


def test_demo_sketch_kept_raw_not_decoded_then_retagged(db):
    cfg = Config(need_token=False)
    cfg.payload_format = "demo_sketch"
    col = Collector(cfg, db, kineis_device_id="217292")
    demo = {"at": "2026-11-28T11:41:57.209Z", "value": "F4082100F20310281F0000000000000000000000"}
    assert col.handle("payload", demo, "mqtt") == "raw-only-demo_sketch"
    assert db.counts() == {"raw_messages": 1, "observations": 0, "acoustic": 0, "impulses": 0}
    assert db.conn.execute("SELECT payload_format FROM raw_messages").fetchone()[0] == "demo_sketch"

    # mock data is always v2 and never re-tagged
    col.handle("mock", _msg(mock_codes(60)), "mock", simulated=True)
    assert db.set_payload_format("v2") == 1          # only the real message changes
    col.reprocess()
    rows = db.conn.execute("SELECT simulated, kineis_device_id FROM observations ORDER BY simulated").fetchall()
    assert rows == [(False, "217292"), (True, None)]  # Kineis ID only on real messages
    assert db.set_payload_format("demo_sketch", until="2026-11-28T11:00:00Z") == 0
    with pytest.raises(psycopg.errors.CheckViolation):
        db.set_payload_format("v3")


def test_bad_values_rejected(db):
    with pytest.raises(psycopg.errors.CheckViolation):
        db.insert_raw("dev", "x", {}, None, "ftp")
