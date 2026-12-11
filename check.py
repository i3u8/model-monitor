#!/usr/bin/env python3
"""Inspection CLI for the model monitor (for the patrol bot).

  check.py --health [--json]        process + per-source health summary
  check.py --new [--json]           items not yet reported (notified=0)
  check.py --mark-notified [--upto ID]   mark reported items notified=1
  check.py --recent N [--json]      latest N captured items (any state)
"""
import argparse, datetime as dt, json, os, sqlite3, sys
from zoneinfo import ZoneInfo

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, "data", "monitor.db")
PID = os.path.join(BASE, "data", "monitor.pid")
STATUS = os.path.join(BASE, "data", "status.json")
PT = ZoneInfo("America/Los_Angeles")


def loc(s):
    if not s:
        return "-"
    try:
        t = dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
        return t.astimezone(PT).strftime("%Y-%m-%d %H:%M PT")
    except Exception:
        return s


def age_min(s):
    try:
        t = dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
        return (dt.datetime.now(dt.timezone.utc) - t).total_seconds() / 60
    except Exception:
        return None


def conn():
    c = sqlite3.connect(DB, timeout=30)
    c.row_factory = sqlite3.Row
    return c


def proc():
    pid, alive = None, False
    try:
        pid = int(open(PID).read().strip())
        os.kill(pid, 0)
        alive = True
    except Exception:
        pass
    return pid, alive


def health(as_json):
    pid, alive = proc()
    c = conn()
    st = json.load(open(STATUS)) if os.path.exists(STATUS) else {}
    interval = st.get("interval_sec", 900)
    run = c.execute("SELECT * FROM runs ORDER BY id DESC LIMIT 1").fetchone()
    last_ok = c.execute("SELECT MAX(last_success_at) m FROM source_health").fetchone()["m"]
    rows = [dict(r) for r in c.execute("SELECT * FROM source_health WHERE enabled=1 ORDER BY source_id")]
    failing = [r for r in rows if (r["consecutive_failures"] or 0) > 0]
    never = [r for r in rows if not r["last_success_at"]]
    a = age_min(run["finished_at"]) if run else None
    stale = a is None or a > interval / 60 * 2.5
    problems = []
    if not alive:
        problems.append("进程未运行 (run via ./run.sh start)")
    if stale:
        problems.append(f"最近一轮巡检已过期: {None if a is None else round(a)} 分钟前 (interval={interval}s)")
    for r in failing:
        if r["consecutive_failures"] >= 3:
            problems.append(f"源连续失败>=3: {r['source_id']} ({r['last_error']})")
    by_cat = {}
    for r in rows:
        d = by_cat.setdefault(r["category"], dict(total=0, ok=0, failing=0))
        d["total"] += 1
        d["ok" if (r["consecutive_failures"] or 0) == 0 and r["last_success_at"] else "failing"] += 1
    out = dict(process_alive=alive, pid=pid, interval_sec=interval,
               last_cycle=dict(run) if run else None, last_success_at=last_ok,
               sources_enabled=len(rows), sources_ok=len([r for r in rows if (r['consecutive_failures'] or 0) == 0 and r['last_success_at']]),
               sources_failing=len(failing), by_category=by_cat,
               failing_sources=[{k: r[k] for k in ("source_id", "name", "last_http_code", "consecutive_failures", "last_error", "last_success_at")} for r in failing],
               items_total=c.execute("SELECT COUNT(*) FROM items").fetchone()[0],
               unnotified=c.execute("SELECT COUNT(*) FROM items WHERE notified=0").fetchone()[0],
               healthy=not problems, problems=problems)
    if as_json:
        print(json.dumps(out, ensure_ascii=False, indent=1))
        return 0 if out["healthy"] else 1
    print(f"HEALTH: {'OK' if out['healthy'] else 'PROBLEM'}")
    print(f"进程: {'存活' if alive else '未运行'} pid={pid}  轮询间隔={interval}s")
    if run:
        print(f"上轮巡检: 结束于 {loc(run['finished_at'])} ({round(a)} 分钟前) 耗时={run['duration_sec']}s ok={run['sources_ok']} failed={run['sources_failed']} new={run['new_items_count']}")
    print(f"上次有源成功: {loc(last_ok)}")
    print(f"源: 启用 {len(rows)} 个, 当前失败 {len(failing)} 个; 条目总数 {out['items_total']}, 待汇报(未通知) {out['unnotified']}")
    for k, d in sorted(by_cat.items(), key=lambda x: str(x[0])):
        print(f"  - {k}: {d['ok']}/{d['total']} ok")
    if failing:
        print("失败的源:")
        for r in failing:
            print(f"  * {r['source_id']} 连续失败={r['consecutive_failures']} http={r['last_http_code']} err={r['last_error']} 上次成功={loc(r['last_success_at'])}")
    for p in problems:
        print("!! " + p)
    return 0 if out["healthy"] else 1


def fmt_rows(rows, as_json):
    # group duplicates of the same URL across sources
    items = [dict(r) for r in rows]
    if as_json:
        print(json.dumps(items, ensure_ascii=False, indent=1))
        return
    if not items:
        print("(none)")
    for i in items:
        flag = "" if i["notified"] else " [NEW]"
        print(f"#{i['id']} [{i['category']}/{i['source_id']}] {i['title']}{flag}")
        print(f"    {i['url']}  published={loc(i['published_at'])} seen={loc(i['first_seen_at'])}")
        if i.get("summary"):
            print(f"    {i['summary'][:160]}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--health", action="store_true")
    ap.add_argument("--new", action="store_true")
    ap.add_argument("--mark-notified", action="store_true")
    ap.add_argument("--upto", type=int, help="with --mark-notified: only ids <= UPTO (default: all)")
    ap.add_argument("--recent", type=int, metavar="N")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    if a.health:
        sys.exit(health(a.json))
    c = conn()
    if a.new:
        rows = c.execute("SELECT * FROM items WHERE notified=0 AND is_baseline=0 ORDER BY id").fetchall()
        fmt_rows(rows, a.json)
        if not a.json:
            print(f"-- {len(rows)} new item(s); max id={max([r['id'] for r in rows], default=0)}")
    elif a.mark_notified:
        q, args = "UPDATE items SET notified=1 WHERE notified=0", []
        if a.upto:
            q += " AND id<=?"
            args.append(a.upto)
        n = c.execute(q, args).rowcount
        c.commit()
        print(f"marked {n} item(s) notified")
    elif a.recent:
        rows = c.execute("SELECT * FROM items ORDER BY COALESCE(published_at,first_seen_at) DESC, id DESC LIMIT ?", (a.recent,)).fetchall()
        fmt_rows(rows, a.json)
    else:
        ap.print_help()


if __name__ == "__main__":
    main()
