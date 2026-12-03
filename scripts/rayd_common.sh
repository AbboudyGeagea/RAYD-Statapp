#!/usr/bin/env bash
# scripts/rayd_common.sh — shared by backup.sh, restore.sh, healthcheck.sh, support_bundle.sh and
# update.sh (support handover, docs/LAUMC_NEXT_SESSION.md "Support handover to Intermedic").
# Sourced, never run. Reads .env without executing it (a value with a space or a $ stays a value).
#
#   RAYD_DIR   the installation (default /opt/rayd; the repository folder on a laptop)

RAYD="${RAYD_DIR:-/opt/rayd}"
ENV_FILE="$RAYD/.env"

# One value of .env: last assignment wins, surrounding quotes removed. Empty when absent.
env_get() {
    [ -f "$ENV_FILE" ] || return 0
    grep -E "^[[:space:]]*$1=" "$ENV_FILE" 2>/dev/null | tail -1 | cut -d= -f2- \
        | sed -e 's/[[:space:]]*$//' -e 's/^"\(.*\)"$/\1/' -e "s/^'\(.*\)'$/\1/"
}

PG_USER="$(env_get POSTGRES_USER)"; PG_USER="${PG_USER:-etl_user}"
PG_MAIN="$(env_get POSTGRES_DB)";   PG_MAIN="${PG_MAIN:-etl_db}"
DB_CONTAINER="${RAYD_DB_CONTAINER:-rayd_db}"
APP_CONTAINER="${RAYD_APP_CONTAINER:-rayd_service}"

if docker compose version >/dev/null 2>&1; then COMPOSE="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then COMPOSE="docker-compose"
else COMPOSE=""; fi

# psql in the database container, one value per line, no headers. $2 = database (default main).
sql() { docker exec -e PGOPTIONS='-c client_min_messages=warning' "$DB_CONTAINER" psql -X -U "$PG_USER" -d "${2:-$PG_MAIN}" -v ON_ERROR_STOP=1 -At -c "$1"; }

db_exists() { [ "$(sql "SELECT 1 FROM pg_database WHERE datname = '$1'" postgres 2>/dev/null)" = 1 ]; }

# Every RAYD database: the main one, then each site's (POSTGRES_DB_<CODE>, utils/site_db.py),
# only those that exist on the server. One name per line.
rayd_databases() {
    local seen=" " name
    for name in "$PG_MAIN" $( [ -f "$ENV_FILE" ] && grep -E '^[[:space:]]*POSTGRES_DB_[A-Z0-9]+=' "$ENV_FILE" \
                                | cut -d= -f2- | tr -d "\"' " ); do
        [ -n "$name" ] || continue
        case "$seen" in *" $name "*) continue ;; esac
        seen="$seen$name "
        db_exists "$name" && echo "$name"
    done
}

# The code running now: VERSION (written by update.sh) or git, else "unknown".
rayd_version() {
    if [ -f "$RAYD/VERSION" ]; then head -1 "$RAYD/VERSION"
    elif git -C "$RAYD" rev-parse --short=8 HEAD >/dev/null 2>&1; then
        echo "$(git -C "$RAYD" rev-parse --short=8 HEAD) $(git -C "$RAYD" log -1 --format=%cd --date=format:%d/%m/%Y)"
    else echo unknown; fi
}

human() { numfmt --to=iec "$1" 2>/dev/null || echo "$1 bytes"; }

# Hide what could identify a patient in text leaving the server (support bundle): lines that look
# like HL7 (segments, ^ name components) are dropped, and so are Postgres' STATEMENT / DETAIL lines
# and the indented SQL under them (they repeat values: "Key (accession)=(...)"); URL query strings
# become ?…; runs of 5+ digits (MRN, accession, phone) become #####. Dates and times keep their
# shorter runs.
scrub() {
    grep -vE '(^|[^A-Za-z])(MSH|PID|PV1|ORC|OBR|OBX|NTE)\||\^|STATEMENT:|DETAIL:|^[[:space:]]' \
        | sed -E -e 's/\?[^ "]*/?…/g' -e 's/[0-9]{5,}/#####/g'
}
