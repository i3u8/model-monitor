#!/usr/bin/env bash
# Manage the resident model monitor.  Usage: ./run.sh {start|stop|restart|status}
cd "$(dirname "$(readlink -f "$0")")" || exit 1
PIDFILE=data/monitor.pid
mkdir -p data logs
alive() { [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; }
case "$1" in
  start)
    if alive; then echo "already running (pid $(cat $PIDFILE))"; exit 0; fi
    rm -f "$PIDFILE"
    setsid nohup python3 monitor.py >> logs/stdout.log 2>&1 < /dev/null &
    for _ in 1 2 3 4 5 6 7 8 9 10; do sleep 0.5; alive && break; done
    if alive; then echo "started (pid $(cat $PIDFILE))"; else echo "FAILED to start, see logs/stdout.log"; exit 1; fi ;;
  stop)
    if ! alive; then echo "not running"; rm -f "$PIDFILE"; exit 0; fi
    pid=$(cat "$PIDFILE"); kill "$pid"
    for _ in $(seq 1 40); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
    if kill -0 "$pid" 2>/dev/null; then kill -9 "$pid"; fi
    rm -f "$PIDFILE"; echo "stopped" ;;
  restart) "$0" stop; "$0" start ;;
  status)
    if alive; then
      pid=$(cat "$PIDFILE"); echo "running pid=$pid uptime=$(ps -o etime= -p "$pid" | tr -d ' ')"
      [ -f data/status.json ] && python3 - <<'PY'
import json;s=json.load(open("data/status.json"));c=s.get("last_cycle") or {}
print(f"interval={s['interval_sec']}s last_cycle={c.get('finished_at')} ok={c.get('sources_ok')} failed={c.get('sources_failed')} new={c.get('new_items_count')} items_total={s['items_total']} unnotified={s['unnotified_new']}")
PY
    else echo "not running"; exit 3; fi ;;
  *) echo "usage: $0 {start|stop|restart|status}"; exit 2 ;;
esac
