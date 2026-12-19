#!/bin/bash
# scripts/rotate_secret_key.sh — a SECRET_KEY of this server's own (security, ported from LAUMC
# 2026-12-19).
#
# install.sh wrote the same SECRET_KEY on every RAYD installation, and the passwords RAYD keeps
# (the PACS account in DB Manager, the mail server) are encrypted with it. This gives the server a
# new random key and re-encrypts what the old one encrypted (scripts/rekey_secrets.py).
#
#   sudo bash scripts/rotate_secret_key.sh check            # changes nothing
#   sudo bash scripts/rotate_secret_key.sh apply            # about a minute without RAYD
#   sudo bash scripts/rotate_secret_key.sh rollback <stamp> # back to the key backed up at <stamp>
#                                                           #   (apply prints it)
# Run from the RAYD folder (the one holding .env and docker-compose.yml), or set RAYD_DIR.
#
# apply: refuses while the ETL runs; backs up .env and the encrypted tables (backups/, root only);
# stops the app; re-encrypts; only then writes the new key into .env and starts the app; checks
# every value reads with it. Everyone signs in again. A failure before .env is written starts the
# app again on the old key with nothing changed. The key is never printed.
# Log: logs/rotate_secret_key_<stamp>.log
#
# The order matters: app.py encrypts at startup every DB Manager password it cannot read, so an app
# started on a new key before the re-encryption would encrypt the PACS password twice.
#
# Afterwards the PACS password itself is still the one install.sh shipped: the hospital's DBA
# changes it on Oracle, then it is typed again in Administration > DB Manager.
set -uo pipefail

MODE="${1:-check}"
RAYD="${RAYD_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
STAMP="$(date +%F_%H%M%S)"
# sha256 of the key install.sh writes on every site (its FIXED_SECRET_KEY), so this file holds no key
SHARED_KEY_SHA=4d2ae9e7e3fa6329ac797e7f351126fed5946ef189c3ee8215dd3e2f125cd52c

say()  { echo "$(date '+%F %T') $*"; }
stop() { say "STOPPED: $*"; exit 1; }

case "$MODE" in check|apply|rollback) ;; *) stop "mode must be check, apply or rollback (got '$MODE')" ;; esac
[ "$(id -u)" = 0 ] || stop "run as root (sudo): .env is readable by root only"
cd "$RAYD" || stop "$RAYD not found"
[ -f .env ] || stop "$RAYD/.env not found (run from the RAYD folder, or set RAYD_DIR)"
[ -f docker-compose.yml ] || stop "$RAYD/docker-compose.yml not found"
mkdir -p logs backups && chmod 700 backups
LOG="logs/rotate_secret_key_$STAMP.log"
exec > >(tee -a "$LOG") 2>&1
if docker compose version >/dev/null 2>&1; then COMPOSE="docker compose"; else COMPOSE="docker-compose"; fi

envval() { grep -m1 "^$1=" "${2:-.env}" | cut -d= -f2- | sed -e 's/^["'\'']//' -e 's/["'\'']$//'; }
PGUSER="$(envval POSTGRES_USER)"; PGDB="$(envval POSTGRES_DB)"
sql() { docker exec rayd_db psql -U "$PGUSER" -d "$PGDB" -v ON_ERROR_STOP=1 -At -c "$1"; }
# CHN has no ETL lock: a run is a RUNNING row of etl_job_log. One older than 6 hours is a run that
# died without closing its row, not a running one.
etl_running() { [ "$(sql "SELECT COUNT(*) FROM etl_job_log WHERE status = 'RUNNING' AND end_time IS NULL AND start_time > now() - interval '6 hours'")" != 0 ]; }
key_sha() { printf '%s' "$1" | sha256sum | cut -c1-64; }
app_up() {
    for _ in $(seq 1 60); do
        docker exec rayd_service true 2>/dev/null && return 0
        sleep 2
    done
    return 1
}
# NEW_SECRET_KEY goes from this shell's environment into the container (-e with no value), so it
# never appears on a command line
rekey_stopped() { NEW_SECRET_KEY="$1" $COMPOSE run --rm --no-deps -T -e NEW_SECRET_KEY rayd-app \
                      python scripts/rekey_secrets.py apply; }

CURRENT="$(envval SECRET_KEY)"
[ -n "$CURRENT" ] || stop "no SECRET_KEY in .env"
say "SECRET_KEY rotation, mode $MODE, log $RAYD/$LOG"
if [ "$(key_sha "$CURRENT")" = "$SHARED_KEY_SHA" ]; then
    say "This server uses the key install.sh gives every site (SHARED KEY)."
else
    say "This server has a key of its own (not the shared one)."
fi
etl_running && stop "the ETL is running: try again when it has finished"
docker exec rayd_service test -f /app/scripts/rekey_secrets.py 2>/dev/null \
    || stop "the app container is not running, or predates this script: rebuild it first (update.sh)"

survey() {
    docker exec rayd_service python scripts/rekey_secrets.py check \
        | tee /dev/stderr | awk '/^UNREADABLE/ {print $2}'
}

if [ "$MODE" = check ]; then
    say "Encrypted values (current = read with this server's key):"
    survey >/dev/null
    say "Nothing changed."
    exit 0
fi

if [ "$MODE" = rollback ]; then
    BACKUP="backups/env_${2:-}"
    [ -n "${2:-}" ] && [ -f "$BACKUP" ] || stop "rollback needs the stamp apply printed (backups/env_<stamp>)"
    TARGET="$(envval SECRET_KEY "$BACKUP")"
    [ -n "$TARGET" ] || stop "$BACKUP holds no SECRET_KEY"
    [ "$TARGET" != "$CURRENT" ] || stop "$BACKUP holds the key in use already"
    UNREAD="$(survey 2>/dev/null)"
    say "Stopping the app"
    $COMPOSE stop rayd-app
    if ! rekey_stopped "$TARGET"; then
        $COMPOSE up -d rayd-app
        stop "re-encryption failed: the app is back on the current key, nothing changed"
    fi
    cp -p "$BACKUP" .env
    $COMPOSE up -d rayd-app
    app_up || stop "the app did not start: sudo docker compose logs --tail 50 rayd-app"
    docker exec -e EXPECT_UNREADABLE="${UNREAD:-0}" rayd_service python scripts/rekey_secrets.py verify \
        || stop "some values do not read with the restored key (see above)"
    say "Done: back on the key of $BACKUP. Everyone signs in again."
    exit 0
fi

# ── apply ─────────────────────────────────────────────────────────────────────
UNREAD="$(survey)"
[ -n "$UNREAD" ] || stop "the survey failed (see above)"
[ "$UNREAD" = 0 ] || say "Note: $UNREAD value(s) read with no key already (broken before today); left as they are."

say "Backing up .env and the encrypted tables to $RAYD/backups (root only)"
cp -p .env "backups/env_$STAMP" && chmod 600 "backups/env_$STAMP" || stop ".env not backed up"
F="backups/secrets_${PGDB}_$STAMP.sql"
docker exec rayd_db pg_dump -U "$PGUSER" -d "$PGDB" --data-only \
    -t public.db_params -t public.settings > "$F" || stop "backup of $PGDB failed"
chmod 600 "$F"

NEW="$(openssl rand -hex 32)"
[ ${#NEW} = 64 ] || stop "openssl did not give a key"

say "Stopping the app"
$COMPOSE stop rayd-app
say "Re-encrypting"
if ! rekey_stopped "$NEW"; then
    $COMPOSE up -d rayd-app
    stop "re-encryption failed: the app is back on the old key, nothing changed"
fi

say "Writing the new key into .env and starting the app"
sed -i "s|^SECRET_KEY=.*|SECRET_KEY=$NEW|" .env
[ "$(envval SECRET_KEY)" = "$NEW" ] || stop ".env was not changed: the values are re-encrypted already, so run: sudo bash $0 rollback $STAMP"
chmod 600 .env
unset NEW
$COMPOSE up -d rayd-app
app_up || stop "the app did not start: sudo docker compose logs --tail 50 rayd-app ; to go back: sudo bash $0 rollback $STAMP"

say "Checking every value reads with the new key"
docker exec -e EXPECT_UNREADABLE="$UNREAD" rayd_service python scripts/rekey_secrets.py verify \
    || stop "some values do not read with the new key. To go back: sudo bash $0 rollback $STAMP"

say "Done. This server has a key of its own; everyone signs in again."
say "Backup of the old key: $RAYD/backups/env_$STAMP (go back: sudo bash $0 rollback $STAMP)"
say "Next: the hospital's DBA changes the PACS account's password on Oracle; then type it in DB Manager."
