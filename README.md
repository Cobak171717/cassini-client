# cassini-app: AllThingsTalk → PostgreSQL client

Arduino + Kineis KIM1 → satellite → AllThingsTalk (Verhaert) → `att_client.py` → PostgreSQL `cassini` → web app.
Payload protocol: `protocol_mvp_tree_bits_kineis_v2` (20 bytes / 160 bits, MSB first).

## Hosts (verified)
- REST: `https://verhaert.allthingstalk.io` (`Authorization: Bearer <device token>`)
- MQTT: `verhaert.allthingstalk.io:8883` (TLS), username `verhaert:<device token>`, any password
- `verhaert.allthingstalk.com` is the web UI only.

## Setup (Windows)
```powershell
& "$env:LOCALAPPDATA\Programs\Python\Python312\python.exe" -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
copy .env.example .env   # then fill ATT_TOKEN and PGPASSWORD
```
Database: `cassini` on PostgreSQL; roles `cassini_app` (owner, used by the client) and
`cassini_read` (SELECT only, for the web app). Tables are created on first start and `cassini_read`
gets SELECT automatically (`PG_READ_ROLE`).

## Run
```powershell
.\.venv\Scripts\python.exe att_client.py assets            # check token, list assets
.\.venv\Scripts\python.exe att_client.py backfill --days 7 # HTTP history only
.\.venv\Scripts\python.exe att_client.py run               # backfill + live MQTT, auto-reconnect
.\.venv\Scripts\python.exe att_client.py mock --count 100  # fake observations (simulated = true)
.\.venv\Scripts\python.exe att_client.py mock --count 0 --every 5   # one fake observation every 5 s
.\.venv\Scripts\python.exe att_client.py reprocess         # rebuild decoded tables from raw_messages
.\.venv\Scripts\python.exe att_client.py mark-format v2 --since 2026-12-01T00:00:00Z  # re-tag real messages + reprocess
.\.venv\Scripts\python.exe migrate_sqlite.py data\att.db   # one-off copy of the old SQLite file (idempotent)
.\.venv\Scripts\python.exe -m pytest -q tests
```
`run` subscribes to `device/<id>/asset/<name>/feed` for every asset; after a reconnect it backfills the gap
via `GET /asset/<assetId>/states?from&to&page`. Duplicates are ignored (UNIQUE + `ON CONFLICT DO NOTHING`).
When the protocol changes (many fields are TBD), fix `decoder.py` and run `reprocess`.

Tests never touch working data: DB tests create a schema `test_<random>` and drop it afterwards
(skipped if PostgreSQL is unreachable). Set `PGSCHEMA=<name>` to point any command at another schema.

## Payload format of real messages
`raw_messages.payload_format`: `v2` (decoded into observations) or `demo_sketch` (stored raw only,
never shown as acoustic). New real messages get `ATT_PAYLOAD_FORMAT` from `.env` (now `demo_sketch`,
because the device runs the demo sketch). After flashing protocol v2 firmware: set `ATT_PAYLOAD_FORMAT=v2`,
restart `run`, and if needed `mark-format v2 --since <flash time>`. Mock data is always `v2`.

## Kinéis metadata: what the platform gives (checked 2026-11-28)
With the device token, AllThingsTalk exposes only:
- per message: `{"at", "value"}` (MQTT feed, `GET /asset/<id>/states`, asset state); `value` = ABCL output;
- `GET /device/<id>` → `networks[networkId="kineis"].data.id` = "Kineis Device ID" (UI label)
  → stored in `observations.kineis_device_id`;
- `GET /device/<id>/logs` → converter log with the incoming 23-byte payload (KIM1 zero padding included).

No satellite, SNR, signal level, frequency, modulation, CRC, message UID/counter or Doppler position
in any of these, and not in the web UI code. Those columns stay NULL for real messages.
They would have to come from Kinéis itself (account on the Kinéis Services Portal
https://services.kineis.com, docs behind login at https://connect.kineis.com), access not available here.

## Input accepted per asset value
- bare payload: hex string, base64, or list of ints, 20 bytes or 23 bytes
  (KIM1 zero-pads 20 → 23: valid lengths are 3/7/11/15/19/23 bytes, KIM1 Integration Manual v2.3 §4.2);
- or an object: payload under `payload|data|raw|hex|userData|rawData` plus Kineis metadata
  (`messageDateUtc`, `messageUid`, `satellite`, `signalLevel`, `snr`, `frequency`, `modulation`,
  `crcOk`, `messageCounter`, `dopplerPosition{dateUtc, latitude, longitude, altitude, errorRadius,
  locationClass, numberOfMessages}`; camelCase or snake_case).
Platform config: `abcl_conversion.json` (one string asset `payload`, see `asset_profiles.json`).

## Time
`start_time_ms` = ms from the start of a UTC hour. The hour comes from `message_date_utc`
(Kineis, else AllThingsTalk `at`): latest moment ≤ reception. Wrong if delivery takes > 1 h.
Interval length is not in the payload: `ATT_OBSERVATION_INTERVAL_S` (default 60).
Offsets/widths: 16 ms/code (15 s, 60 s intervals), 48 ms/code (180 s).

## DB schema (PostgreSQL, schema `public`)
All times are `timestamptz` (UTC). `id` columns are `bigint` identity.
```
raw_messages(id, device_id, asset, raw_json jsonb, platform_ts, received_at,
             source mqtt|http|mock, simulated bool, payload_format v2|demo_sketch)
                                         UNIQUE(device_id, asset, platform_ts)
observations(id, raw_message_id UNIQUE, device_id, simulated bool, payload_hex,
             kineis_device_id, message_date_utc, message_uid, satellite, signal_level, snr, frequency,
             modulation, crc_ok bool, message_counter,
             doppler_date_utc, lat, lon, altitude, error_radius, location_class, number_of_messages,
             start_time_ms, start_time_utc, end_time_utc, interval_s,
             sensor_type 0..7, sensor_type_name, template_id, template_data_hex,
             decoded_json jsonb /*all raw codes*/, warnings jsonb, created_at)
                                         UNIQUE(device_id, start_time_utc, payload_hex, simulated)
             index idx_obs_start(start_time_utc)
acoustic(observation_id PK → observations ON DELETE CASCADE, clipping bool, start_level, end_level,
         peak_level, peak_offset_ms, width_left_ms, width_right_ms /*NULL = undefined*/,
         low_share, mid_share, high_share /*0..63*/, impulse_type 0..3, impulse_type_name,
         dual_extra_count, periodic_first_peak_offset_ms, periodic_mean_period_ms,
         periodic_impulse_count, periodic_mean_peak_level, periodic_period_jitter /*raw*/,
         periodic_mean_duration_ms, periodic_dominant_freq_hz)
impulses(id, observation_id → observations ON DELETE CASCADE, idx 1|2, peak_offset_ms, peak_time_utc,
         peak_level, duration_ms /*single*/, duration_max_ms /*dual upper bound, NULL = >1024*/,
         attack_ms, decay_ms, dominant_freq_hz /*NULL = undetermined*/, low_share, mid_share, high_share)
                                         UNIQUE(observation_id, idx)
v_acoustic  -- observations JOIN acoustic + position, ready for the web app
```
Levels are raw codes 0..255 (scale TBD).
Web app (connect as `cassini_read`): `SELECT * FROM v_acoustic WHERE NOT simulated ORDER BY start_time_utc DESC`.
The server, not the MCU, merges consecutive intervals into physical events.
