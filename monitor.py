#!/usr/bin/env python3
"""AI new-model monitor: resident poller. Sources in sources.json, state in SQLite.

Usage:
  python3 monitor.py                 # run forever (loop every interval_sec)
  python3 monitor.py --once          # single cycle then exit
  python3 monitor.py --once --baseline   # single cycle, mark every found item as baseline (notified=1)
  python3 monitor.py --once --only id1,id2   # restrict to some source ids (testing)
"""
import argparse, concurrent.futures as cf, datetime as dt, json, logging, os, re, shutil
import signal, sqlite3, subprocess, sys, threading, time
from logging.handlers import RotatingFileHandler
from urllib.parse import urljoin

import feedparser
import requests

BASE = os.path.dirname(os.path.abspath(__file__))
CONFIG = os.path.join(BASE, "sources.json")
DB_PATH = os.path.join(BASE, "data", "monitor.db")
PID_FILE = os.path.join(BASE, "data", "monitor.pid")
STATUS_FILE = os.path.join(BASE, "data", "status.json")
LOG_FILE = os.path.join(BASE, "logs", "monitor.log")

log = logging.getLogger("monitor")
STOP = threading.Event()


def utcnow():
    return dt.datetime.now(dt.timezone.utc)


def iso(t=None):
    return (t or utcnow()).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s):
    try:
        return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
    except Exception:
        return None


# ---------------------------------------------------------------- DB
SCHEMA = """
CREATE TABLE IF NOT EXISTS items(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  source_id TEXT NOT NULL, item_key TEXT NOT NULL, category TEXT,
  title TEXT, url TEXT, published_at TEXT, first_seen_at TEXT NOT NULL, summary TEXT,
  is_baseline INTEGER NOT NULL DEFAULT 0, notified INTEGER NOT NULL DEFAULT 0,
  UNIQUE(source_id, item_key));
CREATE INDEX IF NOT EXISTS idx_items_notified ON items(notified, id);
CREATE INDEX IF NOT EXISTS idx_items_seen ON items(first_seen_at);
CREATE TABLE IF NOT EXISTS source_health(
  source_id TEXT PRIMARY KEY, name TEXT, kind TEXT, enabled INTEGER, category TEXT,
  last_run_at TEXT, last_success_at TEXT, last_status TEXT, last_http_code INTEGER,
  consecutive_failures INTEGER DEFAULT 0, last_error TEXT, items_found_last_run INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS runs(
  id INTEGER PRIMARY KEY AUTOINCREMENT, started_at TEXT, finished_at TEXT, duration_sec REAL,
  sources_ok INTEGER, sources_failed INTEGER, new_items_count INTEGER, baseline INTEGER DEFAULT 0);
"""


def db_connect():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript(SCHEMA)
    return c


# ---------------------------------------------------------------- fetch helpers
class Ctx:
    def __init__(self, settings):
        self.s = settings
        self.timeout = settings.get("timeout_sec", 20)
        self.headers = {"User-Agent": settings.get("user_agent", "ModelMonitor/1.0"),
                        "Accept": "*/*", "Accept-Language": "en-US,en;q=0.8"}
        self.http_code = None


def http_get(ctx, url, params=None, headers=None, max_bytes=8_000_000):
    """GET with a hard total deadline (not just per-read timeout)."""
    deadline = time.monotonic() + ctx.timeout
    h = dict(ctx.headers)
    if headers:
        h.update(headers)
    r = requests.get(url, params=params, headers=h, timeout=(8, ctx.timeout), stream=True, allow_redirects=True)
    ctx.http_code = r.status_code
    buf = bytearray()
    for chunk in r.iter_content(65536):
        buf += chunk
        if len(buf) > max_bytes:
            break
        if time.monotonic() > deadline:
            r.close()
            raise TimeoutError(f"total deadline {ctx.timeout}s exceeded")
    r.close()
    if r.status_code >= 400:
        raise RuntimeError(f"HTTP {r.status_code}")
    r.encoding = r.encoding or "utf-8"
    return r, bytes(buf)


def strip_tags(s):
    s = re.sub(r"(?is)<(script|style).*?</\1>", " ", s)
    s = re.sub(r"<[^>]+>", " ", s)
    import html
    return re.sub(r"\s+", " ", html.unescape(s)).strip()


def to_iso(struct):
    if not struct:
        return None
    try:
        return iso(dt.datetime(*struct[:6], tzinfo=dt.timezone.utc))
    except Exception:
        return None


def gh_api(ctx, path, params):
    """GitHub REST: prefer authenticated `gh api` (higher limits) and fall back to unauthenticated."""
    if shutil.which("gh"):
        try:
            args = ["gh", "api", "-X", "GET", path]
            for k, v in params.items():
                args += ["-f", f"{k}={v}"]
            p = subprocess.run(args, capture_output=True, text=True, timeout=ctx.timeout)
            if p.returncode == 0:
                ctx.http_code = 200
                return json.loads(p.stdout)
        except Exception:
            pass
    r, body = http_get(ctx, "https://api.github.com/" + path.lstrip("/"), params=params,
                       headers={"Accept": "application/vnd.github+json"})
    return json.loads(body)


# ---------------------------------------------------------------- fetchers
# each returns list of dict(item_key,title,url,published_at,summary)
def f_rss(src, ctx):
    r, body = http_get(ctx, src["url"])
    feed = feedparser.parse(body)
    if not feed.entries:
        raise ValueError("feed parsed but no entries" + (f" ({feed.bozo_exception})" if feed.get("bozo") else ""))
    out = []
    for e in feed.entries:
        link = e.get("link") or e.get("id")
        key = e.get("id") or link or e.get("title")
        if not key:
            continue
        out.append(dict(item_key=key, title=strip_tags(e.get("title", ""))[:300] or key, url=link,
                        published_at=to_iso(e.get("published_parsed") or e.get("updated_parsed")),
                        summary=strip_tags(e.get("summary", ""))[:500]))
    out.sort(key=lambda x: x["published_at"] or "", reverse=True)
    return out


def f_github_releases(src, ctx):
    ctx_src = dict(src, url=f"https://github.com/{src['repo']}/releases.atom")
    items = f_rss(ctx_src, ctx)
    for i in items:
        i["title"] = f"{src['repo']} {i['title']}"
        # release atom ids are tag URIs; keep link as key for readability
        i["item_key"] = i["url"] or i["item_key"]
    return items


def _slug_title(url):
    slug = url.rstrip("/").rsplit("/", 1)[-1]
    return re.sub(r"[-_]+", " ", slug).strip().capitalize()


def f_html_links(src, ctx):
    r, body = http_get(ctx, src["url"])
    text = body.decode(r.encoding or "utf-8", "replace")
    rx = re.compile(src["link_regex"])
    found = {}
    for m in re.finditer(r'(?is)<a\b[^>]*?href=["\']([^"\'#]+)["\'][^>]*>(.*?)</a>', text):
        u = urljoin(r.url, m.group(1).replace("&amp;", "&"))
        if not rx.search(u):
            continue
        label = strip_tags(m.group(2))
        # drop hash/query so same page dedups
        u = u.split("?")[0]
        if u not in found or (len(label) > len(found[u]) and len(label) < 200):
            found[u] = label
    if not found:
        raise ValueError("page fetched but no links matched link_regex")
    out = []
    for u, label in found.items():
        label = re.sub(r"\s+", " ", label)
        title = label if 8 <= len(label) <= 160 else (label[:160] if label else _slug_title(u))
        out.append(dict(item_key=u, title=title or _slug_title(u), url=u, published_at=None, summary=""))
    return out


def f_html_headings(src, ctx):
    r, body = http_get(ctx, src["url"], max_bytes=6_000_000)
    text = body.decode("utf-8", "replace")
    rx = re.compile(src["heading_regex"])
    hs = [(m.start(), m.end(), m.group(1), strip_tags(m.group(2)))
          for m in re.finditer(r'(?is)<h[23]\b[^>]*?\bid="([^"]+)"[^>]*>(.*?)</h[23]>', text)]
    out = []
    for n, (s, e, hid, htxt) in enumerate(hs):
        if not rx.search(hid):
            continue
        nxt = hs[n + 1][0] if n + 1 < len(hs) else len(text)
        summ = strip_tags(text[e:nxt])[:500]
        htxt = re.sub(r"[\u200b\u00e2\u0080]+", "", htxt).strip()
        out.append(dict(item_key=hid, title=f"{src.get('title_prefix','')}: {htxt}".strip(": "),
                        url=r.url.split("#")[0] + "#" + hid, published_at=None, summary=summ))
    if not out:
        raise ValueError("no headings matched heading_regex")
    return out


def _hf_summary(m):
    bits = [f"pipeline={m.get('pipeline_tag')}", f"lib={m.get('library_name')}",
            f"likes={m.get('likes')}", f"downloads={m.get('downloads')}"]
    if m.get("trendingScore") is not None:
        bits.append(f"trending={m.get('trendingScore')}")
    return " ".join(bits)


def f_hf_org(src, ctx):
    r, body = http_get(ctx, "https://huggingface.co/api/models",
                       params={"author": src["org"], "sort": "createdAt", "direction": -1,
                               "limit": src.get("limit", 30)})
    data = json.loads(body)
    if not isinstance(data, list):
        raise ValueError("unexpected HF response")
    if not data:
        raise ValueError(f"org {src['org']} has no models")
    ex = re.compile(src.get("exclude_regex") or ctx.s.get("hf_exclude_regex") or r"$^")
    out = []
    for m in data:
        mid = m.get("id") or m.get("modelId")
        if not mid or ex.search(mid):
            continue
        out.append(dict(item_key=mid, title=mid, url="https://huggingface.co/" + mid,
                        published_at=(m.get("createdAt") or "")[:19] + "Z" if m.get("createdAt") else None,
                        summary=_hf_summary(m)))
    return out


def f_hf_trending(src, ctx):
    r, body = http_get(ctx, "https://huggingface.co/api/models", params=src["params"])
    data = json.loads(body)
    if not isinstance(data, list) or not data:
        raise ValueError("unexpected/empty HF response")
    cutoff = utcnow() - dt.timedelta(days=src.get("max_age_days", 30))
    ex = re.compile(ctx.s.get("hf_exclude_regex") or r"$^")
    out = []
    for m in data:
        mid = m.get("id")
        ca = (m.get("createdAt") or "")[:19] + "Z"
        t = parse_iso(ca)
        if not mid or not t or t < cutoff or (m.get("likes") or 0) < src.get("min_likes", 20) or ex.search(mid):
            continue
        out.append(dict(item_key=mid, title=mid, url="https://huggingface.co/" + mid, published_at=ca,
                        summary=_hf_summary(m)))
    return out  # may legitimately be empty if nothing new+hot


def f_github_org_repos(src, ctx):
    out, errs = [], []
    for org in src["orgs"]:
        if STOP.is_set():
            break
        try:
            data = gh_api(ctx, f"orgs/{org}/repos", {"sort": "created", "direction": "desc", "per_page": src.get("per_org", 5), "type": "public"})
        except Exception as e:
            errs.append(f"{org}: {e}")
            continue
        for d in data:
            if d.get("fork") or d.get("archived"):
                continue
            out.append(dict(item_key=d["full_name"], title=f"{d['full_name']} - {d.get('description') or ''}"[:300],
                            url=d["html_url"], published_at=d.get("created_at"),
                            summary=f"stars={d.get('stargazers_count')} lang={d.get('language')}"))
    if errs and len(errs) >= len(src["orgs"]) / 2:
        raise RuntimeError("too many org failures: " + "; ".join(errs[:3]))
    if not out:
        raise ValueError("no repos found")
    if errs:
        log.warning("%s partial failures: %s", src["id"], errs[:3])
    return out


def f_github_search(src, ctx):
    since = (utcnow() - dt.timedelta(days=src.get("since_days", 14))).strftime("%Y-%m-%d")
    data = gh_api(ctx, "search/repositories", {"q": src["query"].format(since=since), "sort": "stars", "order": "desc", "per_page": 20})
    if "items" not in data:
        raise ValueError(str(data)[:200])
    out = []
    for d in data["items"]:
        out.append(dict(item_key=d["full_name"], title=f"{d['full_name']} - {d.get('description') or ''}"[:300],
                        url=d["html_url"], published_at=d.get("created_at"),
                        summary=f"stars={d.get('stargazers_count')} lang={d.get('language')}"))
    return out


FETCHERS = {"rss": f_rss, "github_releases": f_github_releases, "html_links": f_html_links,
            "html_headings": f_html_headings, "hf_org": f_hf_org, "hf_trending": f_hf_trending,
            "github_org_repos": f_github_org_repos, "github_search": f_github_search}


def fetch_source(src, settings):
    """Isolated: never raises. Returns dict(status, http, error, items)."""
    ctx = Ctx(settings)
    try:
        items = FETCHERS[src["kind"]](src, ctx)
        items = items[: src.get("max_items", settings.get("max_items_per_source", 40))]
        return dict(status="ok", http=ctx.http_code, error=None, items=items)
    except Exception as e:  # noqa
        return dict(status="error", http=ctx.http_code, error=f"{type(e).__name__}: {e}"[:300], items=[])


# ---------------------------------------------------------------- cycle
def load_config():
    with open(CONFIG, encoding="utf-8") as f:
        return json.load(f)


def due(src, health_row, now):
    mi = src.get("min_interval_sec")
    if not mi or not health_row or not health_row["last_run_at"]:
        return True
    t = parse_iso(health_row["last_run_at"])
    return not t or (now - t).total_seconds() >= mi


def run_cycle(conn, cfg, baseline=False, only=None):
    settings = cfg["settings"]
    started = utcnow()
    t0 = time.monotonic()
    sources = [s for s in cfg["sources"] if (not only or s["id"] in only)]
    now = utcnow()
    health = {r["source_id"]: r for r in conn.execute("SELECT * FROM source_health")}
    # sync enabled flag/metadata for all configured sources
    for s in cfg["sources"]:
        conn.execute("INSERT INTO source_health(source_id,name,kind,enabled,category) VALUES(?,?,?,?,?) "
                     "ON CONFLICT(source_id) DO UPDATE SET name=excluded.name,kind=excluded.kind,enabled=excluded.enabled,category=excluded.category",
                     (s["id"], s["name"], s["kind"], 1 if s.get("enabled", True) else 0, s.get("category")))
    ids = [s["id"] for s in cfg["sources"]]
    conn.execute("UPDATE source_health SET enabled=0 WHERE source_id NOT IN (%s)" % ",".join("?" * len(ids)), ids)
    conn.commit()
    todo = [s for s in sources if s.get("enabled", True) and (only or due(s, health.get(s["id"]), now))]
    results = {}
    workers = settings.get("workers", 8)
    ex = cf.ThreadPoolExecutor(max_workers=workers)
    futs = {ex.submit(fetch_source, s, settings): s for s in todo}
    hard = settings.get("timeout_sec", 20) * 6 + 60
    try:
        for fut in cf.as_completed(futs, timeout=hard * max(1, len(todo) // workers + 1)):
            results[futs[fut]["id"]] = fut.result()
    except cf.TimeoutError:
        log.error("cycle hard timeout; unfinished sources marked failed")
    ex.shutdown(wait=False, cancel_futures=True)

    ok = failed = new_total = 0
    for s in todo:
        res = results.get(s["id"]) or dict(status="error", http=None, error="TimeoutError: cycle hard timeout", items=[])
        h = health.get(s["id"])
        had_success_before = bool(h and h["last_success_at"])
        ts = iso()
        if res["status"] == "ok":
            ok += 1
            # A source never successfully read before is auto-baselined so adding a new
            # source doesn't flood notifications with its back catalogue.
            base = baseline or not had_success_before
            new_here = 0
            for it in res["items"]:
                cur = conn.execute(
                    "INSERT OR IGNORE INTO items(source_id,item_key,category,title,url,published_at,first_seen_at,summary,is_baseline,notified) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (s["id"], it["item_key"], s.get("category"), it["title"], it.get("url"), it.get("published_at"),
                     ts, it.get("summary"), 1 if base else 0, 1 if base else 0))
                if cur.rowcount:
                    new_here += 1
            if not base:
                new_total += new_here
            conn.execute("UPDATE source_health SET last_run_at=?,last_success_at=?,last_status='ok',last_http_code=?,"
                         "consecutive_failures=0,last_error=NULL,items_found_last_run=? WHERE source_id=?",
                         (ts, ts, res["http"], len(res["items"]), s["id"]))
            log.info("ok   %-34s items=%-3d new=%d%s", s["id"], len(res["items"]), 0 if base else new_here, " (baseline)" if base else "")
        else:
            failed += 1
            conn.execute("UPDATE source_health SET last_run_at=?,last_status='error',last_http_code=?,"
                         "consecutive_failures=COALESCE(consecutive_failures,0)+1,last_error=?,items_found_last_run=0 WHERE source_id=?",
                         (ts, res["http"], res["error"], s["id"]))
            log.warning("FAIL %-34s http=%s %s", s["id"], res["http"], res["error"])
    finished = utcnow()
    dur = round(time.monotonic() - t0, 2)
    conn.execute("INSERT INTO runs(started_at,finished_at,duration_sec,sources_ok,sources_failed,new_items_count,baseline) VALUES(?,?,?,?,?,?,?)",
                 (iso(started), iso(finished), dur, ok, failed, new_total, 1 if baseline else 0))
    conn.commit()
    log.info("cycle done: ok=%d failed=%d skipped=%d new=%d duration=%.1fs", ok, failed, len(sources) - len(todo), new_total, dur)
    return dict(started_at=iso(started), finished_at=iso(finished), duration_sec=dur, sources_ok=ok,
                sources_failed=failed, sources_skipped=len(sources) - len(todo), new_items_count=new_total)


def write_status(conn, last, interval, loop_started):
    fails = [dict(r) for r in conn.execute(
        "SELECT source_id,name,last_http_code,consecutive_failures,last_error FROM source_health WHERE enabled=1 AND consecutive_failures>0")]
    st = dict(pid=os.getpid(), loop_started_at=loop_started, updated_at=iso(), interval_sec=interval,
              last_cycle=last, failing_sources=fails,
              sources_total=conn.execute("SELECT COUNT(*) FROM source_health WHERE enabled=1").fetchone()[0],
              items_total=conn.execute("SELECT COUNT(*) FROM items").fetchone()[0],
              unnotified_new=conn.execute("SELECT COUNT(*) FROM items WHERE notified=0").fetchone()[0])
    tmp = STATUS_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(st, f, indent=1, ensure_ascii=False)
    os.replace(tmp, STATUS_FILE)


def setup_logging(verbose):
    os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fh = RotatingFileHandler(LOG_FILE, maxBytes=2_000_000, backupCount=5, encoding="utf-8")
    fh.setFormatter(fmt)
    log.addHandler(fh)
    if verbose or sys.stderr.isatty():
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        log.addHandler(sh)
    log.setLevel(logging.INFO)


def pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--baseline", action="store_true")
    ap.add_argument("--only", help="comma-separated source ids")
    ap.add_argument("--interval", type=int, help="override interval_sec")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    setup_logging(a.verbose or a.once)
    only = set(a.only.split(",")) if a.only else None

    daemon = not a.once
    if daemon:
        if os.path.exists(PID_FILE):
            try:
                old = int(open(PID_FILE).read().strip())
                if old != os.getpid() and pid_alive(old):
                    log.error("already running with pid %d", old)
                    sys.exit(1)
            except ValueError:
                pass
        with open(PID_FILE, "w") as f:
            f.write(str(os.getpid()))
        signal.signal(signal.SIGTERM, lambda *_: STOP.set())
        signal.signal(signal.SIGINT, lambda *_: STOP.set())
    loop_started = iso()
    log.info("monitor start pid=%d once=%s baseline=%s", os.getpid(), a.once, a.baseline)
    try:
        first = True
        while not STOP.is_set():
            cycle_start = time.monotonic()
            interval = 900
            try:
                cfg = load_config()  # reloaded every cycle: edit sources.json without restart
                interval = a.interval or cfg["settings"].get("interval_sec", 900)
                conn = db_connect()
                try:
                    last = run_cycle(conn, cfg, baseline=a.baseline and first, only=only)
                    if not only:
                        write_status(conn, last, interval, loop_started)
                finally:
                    conn.close()
            except Exception:
                log.exception("cycle crashed (will retry next interval)")
            first = False
            if a.once:
                break
            while not STOP.is_set() and time.monotonic() - cycle_start < interval:
                time.sleep(1)
    finally:
        if daemon:
            try:
                if os.path.exists(PID_FILE) and int(open(PID_FILE).read().strip()) == os.getpid():
                    os.remove(PID_FILE)
            except Exception:
                pass
        log.info("monitor exit")


if __name__ == "__main__":
    main()
