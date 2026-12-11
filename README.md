# model-monitor

> **Live showcase:** <https://redreamality.com/model-monitor/> (GitHub Pages, served from `docs/`; also reachable at <https://redreamality.github.io/model-monitor/>)


Resident AI new-model monitoring service covering major LLM labs, video/image generation labs, Hugging Face organizations & trending models, and GitHub model/inference-engine releases.

## Structure

- `sources.json` — Monitored sources & polling configuration (hot-reloaded every cycle)
- `monitor.py` — Main polling loop with per-source timeouts, error isolation, SQLite deduplication, and baseline seeding
- `run.sh` — Daemon lifecycle helper (`start|stop|restart|status`)
- `check.py` — Health check & new-item query CLI (`--health`, `--new`, `--mark-notified`, `--recent`)
- `export_showcase.py` — Exports a sanitized snapshot (`docs/data.json`) from `data/monitor.db`, `data/status.json` and `sources.json` for the showcase page
- `docs/` — Static showcase page (`index.html` + `data.json` + `fonts/`), no build step; shares header, footer, fonts and theme with redreamality.com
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

## Showcase page

`docs/index.html` is a hand-maintained static page (never overwritten by `export_showcase.py`, which only writes `docs/data.json`) that renders `docs/data.json`: headline metrics, a filterable/searchable feed of recent releases, and the matrix of monitored sources with health dots.

It shares UI with the main site <https://redreamality.com/>: the same top nav and footer (absolute `/` paths, so it only works when served under redreamality.com), self-hosted Sora/Inter/JetBrains Mono in `docs/fonts/`, and the same theme contract (`localStorage` key `theme`, `<html class="dark">`), so the light/dark choice stays in sync between the two. Every external link is routed through `/go/?to=<encoded url>` with `rel="noopener noreferrer nofollow"`. When the main site's header or footer changes, update the markup in `docs/index.html` by hand.

```bash
python3 export_showcase.py          # refresh docs/data.json from the live monitor
python3 -m http.server -d docs 8000 # preview at http://localhost:8000
git add docs && git commit -m "Refresh showcase data" && git push
```

The export only contains public fields (source names/URLs, item titles/links/timestamps, health booleans) — never errors, paths, or PIDs.
