#!/usr/bin/env bash
# scripts/support_bundle.sh — one archive with what CHT needs to look at a problem, to send instead
# of describing it. Support handover V6 (docs/LAUMC_NEXT_SESSION.md). Changes nothing.
#
#   sudo bash /opt/rayd/scripts/support_bundle.sh            # -> /opt/rayd/support/rayd_support_<server>_<time>.tar.gz
#   sudo bash /opt/rayd/scripts/support_bundle.sh --hours 6  # log lines of the last 6 hours (default 24)
#
# NO PATIENT DATA: no database rows except the ETL log, migration names and counts; no settings
# except a short list without secrets; no .env, no passwords, no docker inspect (it shows the
# environment). Log lines are filtered (rayd_common.sh scrub): HL7-looking lines dropped, runs of
# 5+ digits (MRN, accession, phone) replaced by #####. Open it and look before sending all the same.
set -uo pipefail
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/rayd_common.sh"

HOURS=24; [ "${1:-}" = --hours ] && HOURS="${2:-24}"
OUT_ROOT="${RAYD_SUPPORT_DIR:-$RAYD/support}"
STAMP="$(date +%F_%H%M)"
NAME="rayd_support_$(hostname -s 2>/dev/null || hostname)_$STAMP"
TMP="$(mktemp -d)"; W="$TMP/$NAME"; mkdir -p "$W/logs" "$OUT_ROOT"
trap 'rm -rf "$TMP"' EXIT
q() { sql "$1" "${2:-$PG_MAIN}" 2>&1 | scrub; }

echo "Collecting (log lines of the last $HOURS h)..."

{
    echo "RAYD support bundle"
    echo "made      $(date '+%d/%m/%Y %H:%M %Z') on $(hostname)"
    echo "version   $(rayd_version)"
    [ -f "$RAYD/VERSION" ] && sed -n 2p "$RAYD/VERSION" | sed 's/^/          /'
    echo; echo "== last commits"; git -C "$RAYD" log -8 --format='%h %cd %s' --date=format:%d/%m/%Y 2>/dev/null
    echo; echo "== files changed on the server (names only)"; git -C "$RAYD" status --short 2>/dev/null | head -40
    echo; echo "== last updates"; tail -10 "$RAYD/logs/deploys.log" 2>/dev/null || echo "(none recorded)"
} > "$W/version.txt"

bash "$RAYD/scripts/healthcheck.sh" > "$W/healthcheck.txt" 2>&1

{
    echo "== uptime"; uptime
    echo; echo "== disk"; df -h 2>/dev/null | grep -vE '^(tmpfs|overlay|shm)'
    echo; echo "== memory"; free -m 2>/dev/null
    echo; echo "== containers"; docker ps -a --format 'table {{.Names}}\t{{.Status}}\t{{.Image}}'
    echo; echo "== container load"; docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' 2>/dev/null
    echo; echo "== docker disk"; docker system df 2>/dev/null
    echo; echo "== backups"; bash "$RAYD/scripts/backup.sh" list 2>/dev/null | tail -12
    echo; echo "== cron"; cat /etc/cron.d/rayd-backup 2>/dev/null || echo "(no backup cron line)"
} > "$W/server.txt" 2>&1

for c in "$APP_CONTAINER" rayd_nlp rayd_proxy "$DB_CONTAINER"; do
    docker logs --since "${HOURS}h" "$c" 2>&1 | tail -3000 | scrub > "$W/logs/$c.log"
done
# The app's own log files: warnings and errors only, with the traceback lines that follow them.
if [ -d "$RAYD/logs" ]; then
    find "$RAYD/logs" -name '*.log' -newermt "-$HOURS hours" -not -path '*/backup/*' 2>/dev/null | while read -r f; do
        rel="${f#$RAYD/logs/}"; rel="${rel//\//_}"
        grep -E -A8 'WARNING|ERROR|CRITICAL|Traceback' "$f" 2>/dev/null | tail -1500 | scrub > "$W/logs/app_$rel"
        [ -s "$W/logs/app_$rel" ] || rm -f "$W/logs/app_$rel"
    done
    cp "$RAYD/logs/backup/backup.log" "$W/logs/backup.log" 2>/dev/null
    cp "$RAYD/logs/backup/restore.log" "$W/logs/restore.log" 2>/dev/null
fi

{
    echo "== ETL log, last 3 days (main database: the ETL runs there for every hospital)"
    q "SELECT to_char(start_time, 'DD/MM HH24:MI') AS started, job_name, status, records_processed AS rows, duration_seconds AS s, LEFT(COALESCE(error_message, ''), 160) AS error FROM etl_job_log WHERE start_time > now() - interval '3 days' ORDER BY start_time DESC LIMIT 150" | column -t -s '|' 2>/dev/null
    for db in $(rayd_databases); do
        echo; echo "== $db"
        echo "size: $(q "SELECT pg_size_pretty(pg_database_size('$db'))")"
        echo "migrations: $(q "SELECT COUNT(*) || ', last ' || COALESCE(MAX(name) FILTER (WHERE name ~ '^[0-9]'), '-') FROM schema_migrations" "$db")"
        echo "last HL7 report received: $(q "SELECT to_char(MAX(received_at), 'DD/MM/YYYY HH24:MI') FROM hl7_oru_reports" "$db")"
        echo "last HIS order received:  $(q "SELECT to_char(MAX(received_at), 'DD/MM/YYYY HH24:MI') FROM hl7_orders" "$db")"
        echo "studies: $(q "SELECT COUNT(*) || ', newest study date ' || COALESCE(to_char(MAX(study_date), 'DD/MM/YYYY'), '-') FROM etl_didb_studies" "$db")"
        echo "sessions: $(q "SELECT string_agg(state || ' ' || n, ', ') FROM (SELECT COALESCE(state, '?') AS state, COUNT(*) AS n FROM pg_stat_activity WHERE datname = '$db' GROUP BY 1) s")"
        echo "queries running over 5 min: $(q "SELECT COUNT(*) FROM pg_stat_activity WHERE datname = '$db' AND state = 'active' AND now() - query_start > interval '5 minutes'")"
        echo "largest tables:"
        q "SELECT relname, pg_size_pretty(pg_total_relation_size(oid)) FROM pg_class WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace ORDER BY pg_total_relation_size(oid) DESC LIMIT 12" "$db" | sed 's/^/    /'
    done
    echo; echo "== settings (no secrets)"
    q "SELECT key || ' = ' || LEFT(value, 60) FROM settings WHERE key IN ('brayn_enabled','staff_left_hidden','demo_mode','smtp_host','smtp_port','smtp_auth_mode','his_sending_apps','site_route_moved_SJH') OR key LIKE 'shift\_%' ORDER BY key"
} > "$W/database.txt" 2>&1

cat > "$W/README.txt" <<EOF
RAYD support bundle for CHT, made $(date '+%d/%m/%Y %H:%M') on $(hostname).
version.txt      code running, recent commits and updates
healthcheck.txt  scripts/healthcheck.sh at the time of the bundle
server.txt       disk, memory, containers, backups
database.txt     ETL log, database sizes, last HL7, migrations (no patient rows)
logs/            container logs of the last $HOURS h and the app's warnings/errors, filtered:
                 HL7-looking lines removed, numbers of 5+ digits shown as #####
EOF

OUT="$OUT_ROOT/$NAME.tar.gz"
tar -czf "$OUT" -C "$TMP" "$NAME" && chmod 600 "$OUT"
echo "Bundle: $OUT ($(du -h "$OUT" | cut -f1))"
echo "Look inside before sending (tar -tzf $OUT); send it to CHT with: what happened, when, which user, a screenshot."
