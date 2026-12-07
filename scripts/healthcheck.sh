#!/usr/bin/env bash
# scripts/healthcheck.sh — is RAYD healthy? One line per check: OK, WARN or FAIL, with what to do.
# Support handover V2 (docs/LAUMC_NEXT_SESSION.md). Changes nothing; safe at any time.
#
#   sudo bash /opt/rayd/scripts/healthcheck.sh           # every check
#   sudo bash /opt/rayd/scripts/healthcheck.sh --problems   # only WARN and FAIL lines (for alerts)
#
# Exit code: 0 all OK, 1 at least one WARN, 2 at least one FAIL.
# Limits, overridable in .env (hours unless said otherwise):
#   RAYD_HC_ORU_WARN_H=12   RAYD_HC_ORU_FAIL_H=36     last radiology report (ORU) received
#   RAYD_HC_ORM_WARN_H=24   RAYD_HC_ORM_FAIL_H=72     last HIS order (ORM) received
#   RAYD_HC_ETL_MAX_H=26                              last successful nightly import of studies
#   RAYD_HC_DISK_WARN_PCT=85  RAYD_HC_DISK_FAIL_PCT=95
#   RAYD_HC_CERT_WARN_DAYS=30 RAYD_HC_CERT_FAIL_DAYS=7
set -uo pipefail
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/rayd_common.sh"

PROBLEMS_ONLY=0; [ "${1:-}" = --problems ] && PROBLEMS_ONLY=1
lim() { local v; v="$(env_get "$1")"; echo "${v:-$2}"; }
ORU_W=$(lim RAYD_HC_ORU_WARN_H 12); ORU_F=$(lim RAYD_HC_ORU_FAIL_H 36)
ORM_W=$(lim RAYD_HC_ORM_WARN_H 24); ORM_F=$(lim RAYD_HC_ORM_FAIL_H 72)
ETL_MAX=$(lim RAYD_HC_ETL_MAX_H 26)
DISK_W=$(lim RAYD_HC_DISK_WARN_PCT 85); DISK_F=$(lim RAYD_HC_DISK_FAIL_PCT 95)
CERT_W=$(lim RAYD_HC_CERT_WARN_DAYS 30); CERT_F=$(lim RAYD_HC_CERT_FAIL_DAYS 7)
BACKUP_ROOT="${RAYD_BACKUP_DIR:-$RAYD/backups}"

if [ -t 1 ]; then G='\033[0;32m'; Y='\033[1;33m'; R='\033[0;31m'; N='\033[0m'; else G=''; Y=''; R=''; N=''; fi
WORST=0
line() {   # line OK|WARN|FAIL "what" "detail"
    case "$1" in
        OK)   [ $PROBLEMS_ONLY = 1 ] && return; printf "${G}[ OK ]${N} %-24s %s\n" "$2" "$3" ;;
        WARN) [ $WORST -lt 1 ] && WORST=1; printf "${Y}[WARN]${N} %-24s %s\n" "$2" "$3" ;;
        FAIL) WORST=2; printf "${R}[FAIL]${N} %-24s %s\n" "$2" "$3" ;;
    esac
}
# Hours since a timestamp the database gives (epoch seconds), "" when none.
hours_since() { [ -n "$1" ] && echo $(( ( $(date +%s) - ${1%.*} ) / 3600 )); }
# RAYD writes these times as hospital time without a zone (Python datetime.now(): ETL log, HL7
# received_at), while LAUMC's Postgres runs on UTC: hours are counted in SQL against hospital time.
HOSP_TZ="$(env_get TZ)"; HOSP_TZ="${HOSP_TZ:-Asia/Beirut}"
hours_sql() { echo "SELECT FLOOR(EXTRACT(EPOCH FROM (now() AT TIME ZONE '$HOSP_TZ') - MAX($1)) / 3600)::int FROM $2"; }
grade_hours() {   # grade_hours "what" hours warn fail "fix"
    if [ -z "$2" ]; then line WARN "$1" "never received — $5"
    elif [ "$2" -ge "$4" ]; then line FAIL "$1" "last ${2} h ago — $5"
    elif [ "$2" -ge "$3" ]; then line WARN "$1" "last ${2} h ago — $5"
    else line OK "$1" "last ${2} h ago"; fi
}

[ $PROBLEMS_ONLY = 1 ] || echo "RAYD health on $(hostname), $(date '+%d/%m/%Y %H:%M'), version $(rayd_version)"

# ── containers ───────────────────────────────────────────────────────────────
for c in rayd_proxy "$APP_CONTAINER" rayd_nlp "$DB_CONTAINER"; do
    st="$(docker inspect -f '{{.State.Status}} {{.RestartCount}} {{if .State.Health}}{{.State.Health.Status}}{{end}}' "$c" 2>/dev/null)"
    if [ -z "$st" ]; then line FAIL "container $c" "missing — cd $RAYD && sudo docker compose up -d"; continue; fi
    set -- $st
    if [ "$1" != running ]; then line FAIL "container $c" "$1 — sudo docker start $c; then: sudo docker logs $c --tail 50"
    elif [ "${3:-}" = unhealthy ]; then line FAIL "container $c" "running but unhealthy — sudo docker logs $c --tail 50"
    elif [ "${2:-0}" -gt 5 ]; then line WARN "container $c" "running, restarted $2 times — sudo docker logs $c --tail 50"
    else line OK "container $c" "running"; fi
done

# ── app and database ─────────────────────────────────────────────────────────
if docker exec "$APP_CONTAINER" curl -sf --max-time 5 http://localhost:8080/health -o /dev/null 2>/dev/null; then
    line OK "web application" "answers"
else
    line FAIL "web application" "does not answer — sudo docker logs $APP_CONTAINER --tail 50"
fi
if ! sql "SELECT 1" >/dev/null 2>&1; then
    line FAIL "database" "does not answer — sudo docker logs $DB_CONTAINER --tail 50"
    echo "(the other checks need the database)"; exit 2
fi
DBS="$(rayd_databases)"
SIZES=""; for db in $DBS; do SIZES="$SIZES$db $(sql "SELECT pg_size_pretty(pg_database_size('$db'))"), "; done
line OK "database" "answers: ${SIZES%, }"

# Migrations in the code not applied (the app applies them at start; update.sh too).
if [ -d "$RAYD/migrations" ]; then
    IN_CODE="$(cd "$RAYD/migrations" && ls -1 [0-9]*.sql 2>/dev/null)"
    for db in $DBS; do
        missing="$(grep -vxFf <(sql "SELECT name FROM schema_migrations" "$db" 2>/dev/null) <<<"$IN_CODE")"
        n="$(grep -c . <<<"$missing")"
        if [ "$n" -gt 0 ]; then line WARN "migrations $db" "$n not applied ($(echo $missing | cut -c1-60)) — sudo docker restart $APP_CONTAINER, then check its log"
        else line OK "migrations $db" "all applied"; fi
    done
fi

# ── nightly import (the ETL runs once, on the main database, for every hospital) ──
H="$(sql "$(hours_sql start_time "etl_job_log WHERE job_name = 'STUDIES_ETL' AND status = 'SUCCESS'")")"
if [ -z "$H" ]; then line FAIL "nightly import" "no successful import of studies on record — ETL Control Room, or: sudo docker logs $APP_CONTAINER | grep -i etl"
elif [ "$H" -ge "$ETL_MAX" ]; then
    LAST="$(sql "SELECT status || ' at ' || to_char(start_time, 'DD/MM HH24:MI') FROM etl_job_log WHERE job_name = 'STUDIES_ETL' ORDER BY start_time DESC LIMIT 1")"
    line FAIL "nightly import" "last success ${H} h ago (latest run: $LAST) — ETL Control Room; PACS reachable?"
else line OK "nightly import" "studies imported ${H} h ago"; fi
FAILED="$(sql "SELECT string_agg(DISTINCT job_name, ', ') FROM etl_job_log WHERE status = 'FAILED' AND start_time > now() - interval '$ETL_MAX hours'")"
[ -n "$FAILED" ] && line WARN "import steps failed" "$FAILED — ETL Control Room shows each error"
STUCK="$(sql "SELECT string_agg(DISTINCT job_name, ', ') FROM etl_job_log WHERE status = 'RUNNING' AND start_time < now() - interval '4 hours' AND start_time > now() - interval '$ETL_MAX hours'")"
[ -n "$STUCK" ] && line WARN "import steps stuck" "running for over 4 h: $STUCK"

# ── HL7 ──────────────────────────────────────────────────────────────────────
grade_hours "radiology reports (ORU)" "$(sql "$(hours_sql received_at hl7_oru_reports)")" "$ORU_W" "$ORU_F" "is Mirth sending? listener: sudo docker logs $APP_CONTAINER | grep -i mllp; firewall: scripts/hl7_firewall.sh"
ORM=""
for db in $DBS; do
    t="$(sql "$(hours_sql received_at hl7_orders)" "$db" 2>/dev/null)"
    [ -n "$t" ] && { [ -z "$ORM" ] || [ "$t" -lt "$ORM" ]; } && ORM="$t"
done
grade_hours "HIS orders (ORM)" "$ORM" "$ORM_W" "$ORM_F" "is the HIS sending through Mirth? same listener as the reports"

# ── NLP worker: reports waiting to be analysed ───────────────────────────────
BACKLOG="$(sql "SELECT COUNT(*) FROM hl7_oru_reports r WHERE r.received_at BETWEEN now() - interval '7 days' AND now() - interval '1 hour' AND NOT EXISTS (SELECT 1 FROM hl7_oru_analysis a WHERE a.report_id = r.id)")"
if [ "${BACKLOG:-0}" -gt 100 ]; then line WARN "NLP worker" "$BACKLOG reports waiting over 1 h — sudo docker logs rayd_nlp --tail 30"
else line OK "NLP worker" "${BACKLOG:-0} reports waiting"; fi

# ── disk ─────────────────────────────────────────────────────────────────────
DOCKER_ROOT="$(docker info --format '{{.DockerRootDir}}' 2>/dev/null)"
for p in "$RAYD" "$DOCKER_ROOT"; do
    [ -n "$p" ] && [ -d "$p" ] || continue
    read -r pct free mnt <<<"$(df -P -h "$p" | awk 'NR==2 {gsub("%","",$5); print $5, $4, $6}')"
    [ -n "${pct:-}" ] || continue
    case " ${SEEN_MNT:-} " in *" $mnt "*) continue ;; esac; SEEN_MNT="${SEEN_MNT:-} $mnt"
    if [ "$pct" -ge "$DISK_F" ]; then line FAIL "disk $mnt" "${pct}% used, $free free — old backups ($BACKUP_ROOT), docker image prune -f"
    elif [ "$pct" -ge "$DISK_W" ]; then line WARN "disk $mnt" "${pct}% used, $free free"
    else line OK "disk $mnt" "${pct}% used, $free free"; fi
done

# ── HTTPS certificate ────────────────────────────────────────────────────────
CERT="$RAYD/nginx/certs/fullchain.pem"
if [ -f "$CERT" ] && command -v openssl >/dev/null; then
    END="$(openssl x509 -enddate -noout -in "$CERT" 2>/dev/null | cut -d= -f2)"
    if [ -n "$END" ]; then
        DAYS=$(( ( $(date -d "$END" +%s 2>/dev/null || echo 0) - $(date +%s) ) / 86400 ))
        WHEN="$(date -d "$END" '+%d/%m/%Y' 2>/dev/null)"
        if [ "$DAYS" -le "$CERT_F" ]; then line FAIL "HTTPS certificate" "expires $WHEN ($DAYS days) — scripts/regenerate_cert.sh"
        elif [ "$DAYS" -le "$CERT_W" ]; then line WARN "HTTPS certificate" "expires $WHEN ($DAYS days) — scripts/regenerate_cert.sh"
        else line OK "HTTPS certificate" "valid until $WHEN ($DAYS days)"; fi
    else line WARN "HTTPS certificate" "cannot read $CERT"; fi
else line WARN "HTTPS certificate" "not checked ($CERT or openssl missing)"; fi

# ── backup ───────────────────────────────────────────────────────────────────
if [ -f "$BACKUP_ROOT/LAST_OK" ]; then
    T="$(date -d "$(head -1 "$BACKUP_ROOT/LAST_OK")" +%s 2>/dev/null)"
    H="$(hours_since "$T")"
    STATUS="$(cat "$BACKUP_ROOT/LAST_STATUS" 2>/dev/null)"
    if [ -z "$H" ]; then line WARN "backup" "cannot read $BACKUP_ROOT/LAST_OK"
    elif [ "$H" -ge 50 ]; then line FAIL "backup" "last good one ${H} h ago — sudo bash $RAYD/scripts/backup.sh; log: $RAYD/logs/backup/backup.log"
    elif [ "$H" -ge 26 ]; then line WARN "backup" "last good one ${H} h ago — is the cron line there? ls /etc/cron.d/rayd-backup"
    elif echo "$STATUS" | grep -q FAILED; then line WARN "backup" "last good one ${H} h ago, but the latest attempt failed: ${STATUS#* * }"
    elif echo "$STATUS" | grep -q 'COPY FAILED'; then line WARN "backup" "${H} h ago, but the copy off the server failed"
    elif echo "$STATUS" | grep -q 'WARNING'; then line WARN "backup" "${H} h ago, ${STATUS##*WARNING: }"
    elif echo "$STATUS" | grep -q 'not set'; then line WARN "backup" "${H} h ago, kept on this server only (RAYD_BACKUP_COPY_TO not set)"
    else line OK "backup" "${H} h ago, copied off the server"; fi
else
    line FAIL "backup" "none yet — sudo bash $RAYD/scripts/backup.sh && sudo bash $RAYD/scripts/backup.sh install-cron"
fi

exit $WORST
