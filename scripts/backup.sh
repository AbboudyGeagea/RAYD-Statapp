#!/usr/bin/env bash
# scripts/backup.sh — backup of RAYD: every database, the database roles, and the configuration
# (.env, certificates, nginx). Support handover S1 (docs/LAUMC_NEXT_SESSION.md).
#
#   sudo bash /opt/rayd/scripts/backup.sh                # nightly backup (what cron runs)
#   sudo bash /opt/rayd/scripts/backup.sh pre-update     # before an update (update.sh calls it)
#   sudo bash /opt/rayd/scripts/backup.sh full           # a complete backup now (image rows too)
#   sudo bash /opt/rayd/scripts/backup.sh list           # the backups on this server
#   sudo bash /opt/rayd/scripts/backup.sh install-cron   # nightly at 02:00 (update.sh does it once)
#
# SMALL AND COMPLETE (operator 2026-12-07: "storage disaster"). At LAUMC two tables are 74 of the
# 84 GB: etl_didb_raw_images and etl_image_locations, one row per image, copied from the PACS.
# No page reads them: they only feed the storage summary (summary_storage_daily), which is in
# every backup. So every backup leaves out THEIR ROWS (their definitions stay), except:
#   weekly    the Sunday 02:00 run, complete; RAYD_BACKUP_FULL_KEEP (default 1) kept
#   full      a complete backup asked by hand
# A small backup restored gives those two tables empty: reports are unchanged (the storage
# history is in the summary), new studies fill them again each night. RAYD_BACKUP_SKIP_ROWS in
# .env replaces the list of tables whose rows are left out ("none" = every backup complete).
#
# Each backup is a folder /opt/rayd/backups/<date>_<time>_<kind>/ holding
#   <database>.dump   pg_dump custom format, one per database (etl_db, etl_db_sjh, ...)
#   globals.sql       database roles (etl_user, the Report Composer's rpt_* roles), for a new server
#   config.tar.gz     .env (passwords, SECRET_KEY), nginx/certs, nginx/conf.d — SECRET: folder is 700
#   MANIFEST.txt      when, which code, sizes, checksums, read-back result
# Every dump is read back (pg_restore -l) before the backup counts. A failed backup removes its
# folder and leaves the last good one in place. Kept: RAYD_BACKUP_KEEP_DAYS (.env, default 7)
# days, and always the 3 newest of each small kind; the complete ones: RAYD_BACKUP_FULL_KEEP.
# Before writing, the free disk is checked against the last backup of the same size class
# (else 40 % of what it dumps), keeping RAYD_BACKUP_MIN_FREE_GB (default 20) free after it.
# Copy off the server: set RAYD_BACKUP_COPY_TO in .env to a mounted folder (NAS, share) or an
# rsync destination (user@host:/path); each good backup is copied there after it is checked.
# Status for the health check: /opt/rayd/backups/LAST_OK and LAST_STATUS; log in
# /opt/rayd/logs/backup/backup.log.
set -uo pipefail
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/rayd_common.sh"

MODE="${1:-nightly}"
BACKUP_ROOT="${RAYD_BACKUP_DIR:-$RAYD/backups}"
KEEP_DAYS="$(env_get RAYD_BACKUP_KEEP_DAYS)"; KEEP_DAYS="${KEEP_DAYS:-7}"
FULL_KEEP="$(env_get RAYD_BACKUP_FULL_KEEP)"; FULL_KEEP="${FULL_KEEP:-1}"
MIN_FREE_GB="$(env_get RAYD_BACKUP_MIN_FREE_GB)"; MIN_FREE_GB="${MIN_FREE_GB:-20}"
SKIP_ROWS="$(env_get RAYD_BACKUP_SKIP_ROWS)"; SKIP_ROWS="${SKIP_ROWS:-etl_didb_raw_images etl_image_locations}"
[ "$SKIP_ROWS" = none ] && SKIP_ROWS=""
SMALL_ROWS="$SKIP_ROWS"
COPY_TO="$(env_get RAYD_BACKUP_COPY_TO)"
LOG_DIR="$RAYD/logs/backup"
CRON_FILE=/etc/cron.d/rayd-backup

mkdir -p "$BACKUP_ROOT" "$LOG_DIR" 2>/dev/null
chmod 700 "$BACKUP_ROOT" 2>/dev/null
LOG="$LOG_DIR/backup.log"

say()  { echo "$(date '+%F %T') $*" | tee -a "$LOG"; }
fail() {
    say "BACKUP FAILED: $*"
    echo "$(date '+%F %T') FAILED $MODE: $*" > "$BACKUP_ROOT/LAST_STATUS"
    cp "$BACKUP_ROOT/LAST_STATUS" "$LOG_DIR/" 2>/dev/null
    [ -n "${DIR:-}" ] && [ -d "$DIR" ] && rm -rf "$DIR"
    exit 1
}

case "$MODE" in
  list)
    printf '%-34s %8s  %-6s %s\n' BACKUP SIZE STATUS CONTENT
    for d in $(ls -1d "$BACKUP_ROOT"/20* 2>/dev/null | sort); do
        st="incomplete"; grep -q '^RESULT OK' "$d/MANIFEST.txt" 2>/dev/null && st="ok"
        what="complete"; grep -q '^rows out' "$d/MANIFEST.txt" 2>/dev/null && what="small (no image rows)"
        printf '%-34s %8s  %-6s %s\n' "$(basename "$d")" "$(du -sh "$d" 2>/dev/null | cut -f1)" "$st" "$what"
    done
    echo; cat "$BACKUP_ROOT/LAST_STATUS" 2>/dev/null || echo "no backup has run yet"
    exit 0 ;;
  install-cron)
    [ "$(id -u)" = 0 ] || { echo "run as root (sudo)"; exit 1; }
    cat > "$CRON_FILE" <<EOF
# RAYD nightly backup (scripts/backup.sh). The ETL runs at 05:00; 02:00 is quiet.
0 2 * * * root RAYD_DIR=$RAYD /bin/bash $RAYD/scripts/backup.sh nightly >/dev/null 2>&1
EOF
    chmod 644 "$CRON_FILE"
    echo "installed $CRON_FILE: nightly at 02:00"
    exit 0 ;;
  nightly|pre-update|before-restore|manual|full) ;;
  *) echo "usage: backup.sh [nightly|pre-update|manual|full|list|install-cron]"; exit 2 ;;
esac

# Sunday's nightly run is the weekly complete backup.
[ "$MODE" = nightly ] && [ "$(date +%u)" = 7 ] && MODE=weekly
case "$MODE" in weekly|full) SKIP_ROWS="" ;; esac

# One backup at a time (mkdir is atomic everywhere; flock is not on every system).
LOCK="$BACKUP_ROOT/.running"
if ! mkdir "$LOCK" 2>/dev/null; then
    if [ -f "$LOCK/pid" ] && kill -0 "$(cat "$LOCK/pid")" 2>/dev/null; then
        say "another backup is running (pid $(cat "$LOCK/pid")); nothing done"; exit 1
    fi
    rm -rf "$LOCK"; mkdir "$LOCK" || fail "cannot take the lock $LOCK"
fi
echo $$ > "$LOCK/pid"
trap 'rm -rf "$LOCK"' EXIT

sql "SELECT 1" >/dev/null 2>&1 || fail "the database does not answer ($DB_CONTAINER)"
DBS="$(rayd_databases)"
[ -n "$DBS" ] || fail "no RAYD database found"

# Room for it. need_room sets TOTAL (the databases), LEFT (the rows left out) and NEED: the last
# good backup of the same size class plus a quarter, else 40 % of what is dumped (a compressed
# dump is about 1/3 of the database, measured for the SJH move). RAYD_BACKUP_MIN_FREE_GB must
# stay free after it, so a backup never fills the disk.
need_room() {
    local db t d small lastsame=""
    TOTAL=0; LEFT=0
    for db in $DBS; do
        TOTAL=$(( TOTAL + $(sql "SELECT pg_database_size('$db')") ))
        for t in $SKIP_ROWS; do
            LEFT=$(( LEFT + $(sql "SELECT COALESCE(pg_total_relation_size(to_regclass('public.$t')), 0)" "$db") ))
        done
    done
    for d in $(ls -1d "$BACKUP_ROOT"/20* 2>/dev/null | sort -r); do
        grep -q '^RESULT OK' "$d/MANIFEST.txt" 2>/dev/null || continue
        if grep -q '^rows out' "$d/MANIFEST.txt"; then small=1; else small=0; fi
        if { [ -n "$SKIP_ROWS" ] && [ $small = 1 ]; } || { [ -z "$SKIP_ROWS" ] && [ $small = 0 ]; }; then lastsame="$d"; break; fi
    done
    if [ -n "$lastsame" ]; then NEED=$(( $(du -sb "$lastsame" | cut -f1) * 5 / 4 ))
    else NEED=$(( (TOTAL - LEFT) * 4 / 10 )); fi
    FREE="$(df -P -B1 "$BACKUP_ROOT" 2>/dev/null | awk 'NR==2 {print $4}')"
    [ -z "$FREE" ] || [ "$FREE" -ge $(( NEED + MIN_FREE_GB * 1073741824 )) ]
}
NOTE=""
if ! need_room; then
    if [ "$MODE" = weekly ]; then
        # Sunday: no room for the complete one; tonight's small backup still runs, and the
        # status says why (System Status shows it, the alert email carries it).
        NOTE="no room for the weekly complete backup ($(human "$FREE") free, about $(human "$NEED") needed); small one taken instead"
        say "$NOTE"
        MODE=nightly; SKIP_ROWS="$SMALL_ROWS"
        need_room || fail "not enough disk for the backup: $(human "$FREE") free, about $(human "$NEED") needed and $MIN_FREE_GB GB must stay free"
    else
        fail "not enough disk for the backup: $(human "$FREE") free, about $(human "$NEED") needed and $MIN_FREE_GB GB must stay free"
    fi
fi
EXCL=()
for t in $SKIP_ROWS; do EXCL+=("--exclude-table-data=public.$t"); done

STAMP="$(date +%F_%H%M%S)"
DIR="$BACKUP_ROOT/${STAMP}_$MODE"
mkdir -p "$DIR" && chmod 700 "$DIR" || fail "cannot create $DIR"
say "backup $MODE to $DIR: $(echo $DBS | tr ' ' ',') ($(human "$TOTAL") in the databases$( [ -n "$SKIP_ROWS" ] && echo ", rows of $(echo $SKIP_ROWS | tr ' ' ',') left out: $(human "$LEFT")"))"
START=$SECONDS
{
    echo "RAYD backup"
    echo "kind      $MODE"
    echo "started   $(date '+%d/%m/%Y %H:%M:%S %Z')"
    echo "server    $(hostname)"
    echo "code      $(rayd_version)"
    echo "databases $(echo $DBS)"
    if [ -n "$SKIP_ROWS" ]; then
        echo "rows out  $(echo $SKIP_ROWS)  (copies of the PACS; restored empty, refilled by the nightly ETL; the storage summary is in this backup)"
    else
        echo "content   complete"
    fi
} > "$DIR/MANIFEST.txt"

for db in $DBS; do
    f="$DIR/$db.dump"
    docker exec "$DB_CONTAINER" pg_dump -U "$PG_USER" -Fc ${EXCL[@]+"${EXCL[@]}"} "$db" > "$f" || fail "pg_dump of $db failed"
    [ "$(head -c 5 "$f")" = PGDMP ] || fail "$db: the dump is not a Postgres archive"
    entries="$(docker exec -i "$DB_CONTAINER" pg_restore -l < "$f" 2>/dev/null | grep -c ';')"
    [ "${entries:-0}" -gt 10 ] || fail "$db: the dump cannot be read back"
    migr="$(sql "SELECT COUNT(*) || ' (last ' || COALESCE(MAX(name) FILTER (WHERE name ~ '^[0-9]'), '-') || ')' FROM schema_migrations" "$db" 2>/dev/null)"
    echo "dump      $db.dump  $(du -h "$f" | cut -f1)  $entries entries  migrations $migr" >> "$DIR/MANIFEST.txt"
    say "  $db: $(du -h "$f" | cut -f1), $entries entries, read back"
done

docker exec "$DB_CONTAINER" pg_dumpall -U "$PG_USER" --globals-only > "$DIR/globals.sql" \
    || fail "pg_dumpall --globals-only failed"
echo "roles     globals.sql  $(grep -c '^CREATE ROLE' "$DIR/globals.sql") roles" >> "$DIR/MANIFEST.txt"

CONF=()
for p in .env nginx/certs nginx/conf.d; do [ -e "$RAYD/$p" ] && CONF+=("$p"); done
if [ ${#CONF[@]} -gt 0 ]; then
    tar -czf "$DIR/config.tar.gz" -C "$RAYD" "${CONF[@]}" || fail "cannot archive the configuration"
    chmod 600 "$DIR/config.tar.gz"
    echo "config    config.tar.gz  ${CONF[*]}  (SECRET: passwords and SECRET_KEY)" >> "$DIR/MANIFEST.txt"
fi

( cd "$DIR" && sha256sum *.dump globals.sql config.tar.gz 2>/dev/null ) > "$DIR/SHA256SUMS"
echo "took      $(( SECONDS - START )) s, $(du -sh "$DIR" | cut -f1) in all" >> "$DIR/MANIFEST.txt"
echo "RESULT OK" >> "$DIR/MANIFEST.txt"
date '+%F %T' > "$BACKUP_ROOT/LAST_OK"
echo "$DIR" >> "$BACKUP_ROOT/LAST_OK"
# The last complete one too: System Status warns when it is over 8 days old.
[ -z "$SKIP_ROWS" ] && { date '+%F %T'; echo "$DIR"; } > "$BACKUP_ROOT/LAST_FULL"
say "backup OK in $(( SECONDS - START )) s, $(du -sh "$DIR" | cut -f1)"

# ── copy off the server ──────────────────────────────────────────────────────
COPIED="not set (RAYD_BACKUP_COPY_TO)"
if [ -n "$COPY_TO" ]; then
    if [[ "$COPY_TO" == *:* ]]; then
        if command -v rsync >/dev/null && rsync -a "$DIR" "$COPY_TO/"; then COPIED="copied to $COPY_TO"
        else COPIED="COPY FAILED to $COPY_TO"; fi
    elif [ -d "$COPY_TO" ] && cp -a "$DIR" "$COPY_TO/"; then
        COPIED="copied to $COPY_TO"
        # The same retention there.
        find "$COPY_TO" -mindepth 1 -maxdepth 1 -type d -name '20*' -mtime +"$KEEP_DAYS" -exec rm -rf {} + 2>/dev/null
    else COPIED="COPY FAILED to $COPY_TO (not a mounted folder?)"; fi
    say "off-server copy: $COPIED"
fi

# ── retention: small ones older than KEEP_DAYS go, but never the 3 newest of a kind;
#    complete ones (weekly, full): the FULL_KEEP newest stay, whatever their age ──
for kind in nightly pre-update before-restore manual; do
    ls -1d "$BACKUP_ROOT"/20*_"$kind" 2>/dev/null | sort -r | tail -n +4 | while read -r old; do
        if [ -n "$(find "$old" -maxdepth 0 -mtime +"$KEEP_DAYS" 2>/dev/null)" ]; then
            rm -rf "$old" && say "removed old backup $(basename "$old")"
        fi
    done
done
for old in $(ls -1d "$BACKUP_ROOT"/20*_weekly "$BACKUP_ROOT"/20*_full 2>/dev/null | xargs -rn1 basename | sort -r | tail -n +$(( FULL_KEEP + 1 ))); do
    rm -rf "${BACKUP_ROOT:?}/$old" && say "removed old complete backup $old"
done

echo "$(date '+%F %T') OK $MODE $DIR; off-server: $COPIED${NOTE:+; WARNING: $NOTE}" > "$BACKUP_ROOT/LAST_STATUS"
# The same for the web app, which sees /opt/rayd/logs but not the backups (System status page,
# alert emails: utils/system_health.py).
cp "$BACKUP_ROOT/LAST_OK" "$BACKUP_ROOT/LAST_STATUS" "$LOG_DIR/" 2>/dev/null
[ -f "$BACKUP_ROOT/LAST_FULL" ] && cp "$BACKUP_ROOT/LAST_FULL" "$LOG_DIR/" 2>/dev/null
case "$COPIED" in *FAILED*) exit 3 ;; esac
exit 0
