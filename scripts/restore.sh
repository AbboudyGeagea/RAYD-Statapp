#!/usr/bin/env bash
# scripts/restore.sh — put a backup made by scripts/backup.sh back. Support handover S2
# (docs/LAUMC_NEXT_SESSION.md).
#
#   sudo bash /opt/rayd/scripts/restore.sh list                       # the backups
#   sudo bash /opt/rayd/scripts/restore.sh <backup>                   # every database in it
#   sudo bash /opt/rayd/scripts/restore.sh <backup> etl_db            # one database
#   options:  --yes               no question (update.sh --rollback asks before calling this)
#             --no-safety-backup  skip the backup of the current state taken first
#             --globals           also the database roles (a new server)
#             --config            also .env, certificates and nginx (a new server; overwrites them)
#
# <backup> is a folder name from `list` (e.g. 2026-12-03_020000_nightly) or a full path.
#
# WHAT IS LOST: everything written to the restored databases after the backup was taken — HL7
# messages received since, users or settings changed since. The nightly ETL fetches PACS and RIS
# rows again; HL7 messages are not sent again. That is why a backup of the current state is taken
# first (kind before-restore), so a restore can itself be undone.
#
# SMALL BACKUPS (every one but the Sunday "weekly" and a "full", scripts/backup.sh): they hold
# no rows of etl_didb_raw_images and etl_image_locations, so those two come back EMPTY. No page
# reads them (the storage figures are in summary_storage_daily, restored) and new studies fill
# them again each night. To have their rows too, restore the last weekly / full backup instead.
#
# How: each database is restored into <db>__restoring next to the live one. Only when that has
# worked are the two swapped (the live one renamed <db>__replaced_<time>, then dropped at the end).
# A restore that fails leaves the live database as it was. The app and NLP worker are stopped
# during the swap only, and never while the nightly ETL runs.
set -uo pipefail
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/rayd_common.sh"

BACKUP_ROOT="${RAYD_BACKUP_DIR:-$RAYD/backups}"
NLP_CONTAINER="${RAYD_NLP_CONTAINER:-rayd_nlp}"
ETL_LOCK_ID=872951065          # ETL_JOBS/etl_runner.py _ETL_SYNC_LOCK_ID: held while the ETL runs
LOG_DIR="$RAYD/logs/backup"; mkdir -p "$LOG_DIR" 2>/dev/null
LOG="$LOG_DIR/restore.log"

say()  { echo "$(date '+%F %T') $*" | tee -a "$LOG"; }
stop() { say "RESTORE STOPPED: $*"; exit 1; }

[ "${1:-}" = list ] && exec bash "$RAYD/scripts/backup.sh" list
[ $# -ge 1 ] || { sed -n '2,15p' "$0"; exit 2; }

SRC="$1"; shift
YES=0; SAFETY=1; GLOBALS=0; CONFIG=0; ONLY=()
for a in "$@"; do
    case "$a" in
        --yes) YES=1 ;; --no-safety-backup) SAFETY=0 ;; --globals) GLOBALS=1 ;; --config) CONFIG=1 ;;
        -*) stop "unknown option $a" ;;
        *) ONLY+=("$a") ;;
    esac
done

[ -d "$SRC" ] || SRC="$BACKUP_ROOT/$SRC"
[ -d "$SRC" ] || stop "no backup folder $SRC (see: restore.sh list)"
grep -q '^RESULT OK' "$SRC/MANIFEST.txt" 2>/dev/null || stop "$SRC is not a complete backup (no RESULT OK in MANIFEST.txt)"
if [ -f "$SRC/SHA256SUMS" ]; then
    ( cd "$SRC" && sha256sum -c --quiet SHA256SUMS ) || stop "the backup's checksums do not match: files damaged"
fi

if [ ${#ONLY[@]} -gt 0 ]; then DBS="${ONLY[*]}"
else DBS="$(cd "$SRC" && ls -1 *.dump 2>/dev/null | sed 's/\.dump$//' | tr '\n' ' ')"; fi
for db in $DBS; do [ -f "$SRC/$db.dump" ] || stop "the backup holds no $db.dump"; done
[ -n "${DBS// /}" ] || stop "nothing to restore"

sql "SELECT 1" postgres >/dev/null 2>&1 || stop "the database server does not answer ($DB_CONTAINER)"

echo
echo "  Restore from : $SRC"
sed -n 's/^started   /  Backup taken : /p; s/^code      /  Its code     : /p' "$SRC/MANIFEST.txt"
echo "  Running code : $(rayd_version)"
echo "  Databases    : $DBS"
if grep -q '^rows out' "$SRC/MANIFEST.txt"; then
    echo "  Content      : small backup: $(sed -n 's/^rows out  \([^(]*\).*/\1/p' "$SRC/MANIFEST.txt")come back EMPTY"
    echo "                 (no page reads them; storage figures are kept; refilled for new studies each night)"
else
    echo "  Content      : complete"
fi
[ $GLOBALS = 1 ] && echo "  + database roles (globals.sql)"
[ $CONFIG = 1 ]  && echo "  + .env, certificates, nginx (overwritten)"
echo "  Everything written to these databases since the backup is LOST (HL7 received since,"
echo "  user and setting changes). A backup of the current state is taken first: $([ $SAFETY = 1 ] && echo yes || echo NO)."
echo
if [ $YES = 0 ]; then
    [ -t 0 ] || stop "no terminal to confirm on; run it in a terminal or add --yes"
    read -r -p "  Type RESTORE to go on: " answer
    [ "$answer" = RESTORE ] || stop "not confirmed; nothing done"
fi
[ "$(id -u)" = 0 ] || [ -n "${RAYD_ALLOW_NON_ROOT:-}" ] || stop "run as root (sudo)"

etl_running() { [ "$(sql "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = $ETL_LOCK_ID AND objsubid = 1")" != 0 ]; }
for i in $(seq 1 24); do etl_running || break; say "the nightly ETL is running; waiting 5 minutes"; sleep 300; done
etl_running && stop "the ETL has been running for 2 hours; nothing done"

say "restore from $SRC: $DBS"
if [ $SAFETY = 1 ]; then
    say "backup of the current state first"
    bash "$RAYD/scripts/backup.sh" before-restore || stop "the backup of the current state failed; nothing restored"
fi

if [ $GLOBALS = 1 ]; then
    say "database roles from globals.sql (roles that exist already are kept)"
    docker exec -i "$DB_CONTAINER" psql -X -q -U "$PG_USER" -d postgres < "$SRC/globals.sql" 2>&1 \
        | grep -v 'already exists' | sed 's/^/    /' | tee -a "$LOG"
fi

# ── 1. each database restored next to the live one ───────────────────────────
STAMP="$(date +%Y%m%d%H%M%S)"
for db in $DBS; do
    tmp="${db}__restoring"
    say "$db: restoring into $tmp"
    sql "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '$tmp'" postgres >/dev/null
    sql "DROP DATABASE IF EXISTS \"$tmp\"" postgres >/dev/null || stop "cannot drop an old $tmp"
    sql "CREATE DATABASE \"$tmp\" OWNER \"$PG_USER\"" postgres >/dev/null || stop "cannot create $tmp"
    ERR="$(docker exec -i "$DB_CONTAINER" pg_restore -U "$PG_USER" -d "$tmp" < "$SRC/$db.dump" 2>&1)"
    NERR="$(echo "$ERR" | grep -c 'pg_restore: error' || true)"
    if [ "$NERR" -gt 0 ]; then
        echo "$ERR" | grep 'pg_restore: error' | head -20 | sed 's/^/    /' | tee -a "$LOG"
        sql "DROP DATABASE IF EXISTS \"$tmp\"" postgres >/dev/null
        stop "$db: $NERR errors while restoring; the live database is untouched"
    fi
    n="$(sql "SELECT COUNT(*) FROM schema_migrations" "$tmp" 2>/dev/null)"
    [ -n "$n" ] && [ "$n" -gt 0 ] || stop "$db: the restored copy has no schema_migrations; the live database is untouched"
    say "$db: restored copy ready ($n migrations)"
done

# ── 2. the swap, app and NLP worker stopped meanwhile ────────────────────────
say "stopping the app and the NLP worker for the swap"
docker stop "$APP_CONTAINER" "$NLP_CONTAINER" >/dev/null 2>&1
for db in $DBS; do
    tmp="${db}__restoring"; old="${db}__replaced_$STAMP"
    sql "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname IN ('$db', '$tmp') AND pid <> pg_backend_pid()" postgres >/dev/null
    if db_exists "$db"; then
        sql "ALTER DATABASE \"$db\" RENAME TO \"$old\"" postgres >/dev/null \
            || { docker start "$APP_CONTAINER" "$NLP_CONTAINER" >/dev/null; stop "$db: cannot rename the live database (still in use?); app restarted, nothing swapped"; }
    fi
    sql "ALTER DATABASE \"$tmp\" RENAME TO \"$db\"" postgres >/dev/null || {
        db_exists "$old" && sql "ALTER DATABASE \"$old\" RENAME TO \"$db\"" postgres >/dev/null
        docker start "$APP_CONTAINER" "$NLP_CONTAINER" >/dev/null
        stop "$db: cannot put the restored copy in place; the live database was put back"; }
    say "$db: swapped (the previous one is $old until the end)"
done

if [ $CONFIG = 1 ] && [ -f "$SRC/config.tar.gz" ]; then
    say "configuration (.env, certificates, nginx) from config.tar.gz"
    tar -xzf "$SRC/config.tar.gz" -C "$RAYD" || say "WARNING: the configuration could not be unpacked"
fi

say "starting the app and the NLP worker"
docker start "$APP_CONTAINER" "$NLP_CONTAINER" >/dev/null 2>&1
OKAPP=0
for i in $(seq 1 40); do
    if docker exec "$APP_CONTAINER" curl -sf --max-time 5 http://localhost:8080/health -o /dev/null 2>/dev/null; then OKAPP=1; break; fi
    sleep 3
done
[ $OKAPP = 1 ] && say "the app answers" || say "WARNING: the app does not answer yet: docker logs $APP_CONTAINER --tail 30"

# ── 3. the replaced databases go (the before-restore backup holds them) ──────
for db in $DBS; do
    old="${db}__replaced_$STAMP"
    if db_exists "$old"; then
        if [ $SAFETY = 1 ]; then
            sql "DROP DATABASE \"$old\"" postgres >/dev/null && say "dropped $old (kept in the before-restore backup; a small one holds no image rows)"
        else
            say "KEPT $old (no backup of it was taken); drop it when sure: docker exec $DB_CONTAINER psql -U $PG_USER -d postgres -c 'DROP DATABASE \"$old\"'"
        fi
    fi
done

for db in $DBS; do
    say "$db now: $(sql "SELECT COUNT(*) FROM schema_migrations" "$db") migrations, $(sql "SELECT COUNT(*) FROM etl_didb_studies" "$db" 2>/dev/null || echo '?') studies"
done
say "restore done"
