# model-monitor

Resident AI new-model monitoring service covering major LLM labs, video/image generation labs, Hugging Face organizations & trending models, and GitHub model/inference-engine releases.

## Structure

- `sources.json` — Monitored sources & polling configuration (hot-reloaded every cycle)
- `monitor.py` — Main polling loop with per-source timeouts, error isolation, SQLite deduplication, and baseline seeding
- `run.sh` — Daemon lifecycle helper (`start|stop|restart|status`)
- `check.py` — Health check & new-item query CLI (`--health`, `--new`, `--mark-notified`, `--recent`)
- `data/` — Runtime state (`monitor.db`, `monitor.pid`, `status.json`, gitignored)
- `logs/` — Rotating logs (`monitor.log`, gitignored)

## Usage

```bash
# Seed baseline once
python3 monitor.py --once --baseline

# Start / inspect / stop resident daemon
./run.sh start
./run.sh status
./run.sh stop

# Health check & newly discovered items
python3 check.py --health --json
python3 check.py --new --json
python3 check.py --mark-notified
python3 check.py --recent 10
```
