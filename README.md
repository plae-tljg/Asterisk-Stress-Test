# Asterisk Stress-Tests (deprecated archive)

Consolidated archive of the older Asterisk call stress-test experiments, folded
together for reference and deprecation. **No longer actively maintained.**

## Status

These were test/diagnostic projects for load-testing an Asterisk PBX
(`192.168.10.181`) by simulating concurrent calls (AMI-originated through a
`Local/` channel to a fixed endpoint) and running FastAGI servers that hit a
PostgreSQL database. The experimentation went through several generations; this
folder keeps the final working set at the top level and files the superseded
variants under `legacy/`.

## Environment

- Target Python: **3.10** (all original venvs were `3.10.18`).
- The venv is **not archived** — recreate it:

```bash
python3.10 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

All code imports were verified against these packages (pyst2/`asterisk`,
`asterisk-ami`, `pyVoIP`, `pika`, `psycopg2`, `psutil`). `psql_examples/`
only needs `psycopg2` (already covered).

## Layout

```
ami_server_call_accurate.py     ⭐ canonical: AMI concurrent call generator (fixed retry/channel logic)
ami_server_call_concurrent.py     earlier AMI generator (kept for comparison)
fastagi_concurrent_shared.py    ⭐ canonical: FastAGI server, shared-memory (multiprocessing.Queue) + background_db_processor
fastagi_concurrent_optimized.py   FastAGI variant: no file locks, reduced logging
fastagi_concurrent_memory.py      FastAGI variant: in-memory collector + background_db_writer
fastagi_concurrent.py             original FastAGI server (direct DB writes)
background_db_processor.py      ⭐ canonical: background DB writer for the shared-memory variant
background_db_writer.py           earlier background writer (in-memory collector variant)
start_memory_system.py            launcher that starts background_db_writer + fastagi_concurrent_memory
src/                              merged package tree (db / utils / monitor helpers)
settings/                         Asterisk side: pjsip.conf (1200 endpoints), extensions.conf, audio_files.csv
monitor/                          standalone tools: log_analyzer.py, simplify_asterisk_log.py, asterisk_server_monitor.sh
legacy/                           superseded experiments: agi (no-db/rabbitmq/test_play), ami (full_cycle/optimized/verbose/single), softphone, rabbitmq
psql_examples/                    tiny Postgres examples (INSERT ... RETURNING vs currval)
corpus/                           test audio (WAV call recordings used by the ASR/load scripts)
asr/                              GPU ASR/RAG load generator (gpu_isolator.py) + run command + results
logs/                             sample session logs from the Oct 2025 runs
NOTE.md                           notes on the stress-test attempts + Asterisk config tuning
useful_cmd.txt                    Asterisk CLI / AMI watch one-liners
```

## Canonical run flow

1. Asterisk dialplan already set per `settings/extensions.conf` +
   `settings/pjsip.conf` (see `NOTE.md` for VM tuning).
2. Start the FastAGI server:
   ```bash
   .venv/bin/python fastagi_concurrent_shared.py
   ```
   or the in-memory variant:
   ```bash
   .venv/bin/python start_memory_system.py
   ```
3. Start the background DB writer (only for the shared / memory variants):
   ```bash
   .venv/bin/python background_db_processor.py
   ```
4. Fire concurrent calls:
   ```bash
   .venv/bin/python ami_server_call_accurate.py --calls 600 --workers 600 --retries 3 --delay 1.0
   ```
5. Watch load: `useful_cmd.txt`, or `monitor/asterisk_server_monitor.sh`.

## Known quirks (do not "fix" — deprecated)

- **Python 3.8 → 3.10 migration:** some `__pycache__` dirs still contained
  `cpython-38` bytecode (removed in this archive). Code now targets 3.10 only.
- **`asyncio==4.0.0`** was listed in the old requirements — it is an obsolete,
  empty PyPI placeholder. Removed; stdlib `asyncio` is used.
- **Hardcoded credentials / IPs:** DB (`postgres`/`password` on
  `192.168.10.181`), AMI (`amiuser`/`password`), SIP (`password`), RabbitMQ
  (`guest`). All dummy test values for the internal lab network
  (`192.168.10.x`). `src/utils/config.py` also hardcodes `VENV_PATH`.
- **Config divergence:** the two source projects differed only in `src/utils/config.py`
  DB host (`192.168.10.181` vs `localhost`). This archive keeps `192.168.10.181`;
  switch to `localhost` if running against a local Postgres.
- **`src/monitor/ami_channel_monitor.py`** must stay in the `src` tree (imported
  by `fastagi_concurrent.py`); the other monitor tools live in `monitor/`.

## Provenance

Folded together on 2026-09-03 from:
- `phone_stress_test/` — original project (git repo, history on GitHub: `plae-tljg/Asterisk-Stress-Test`)
- `phone_test_simplify/` — simplified/optimized derived copy
- `test_psql/` → `psql_examples/`
- `testing_recording/` + `node004.wav` → `corpus/`
- `ASR/` → `asr/` (leftover from the `phone_ai` project's GPU load testing)