#!/usr/bin/env bash
# update.sh — Safe in-place update for existing RAYD installations
#
# ┌─────────────────────────────────────────────────────────────┐
# │  USE THIS when:                                             │
# │  • Pulling new code/fixes to an existing live site          │
# │  • New database migrations need to be applied               │
# │  • requirements.txt changed (new Python packages)           │
# │                                                             │
# │  DO NOT USE for fresh installations → use install.sh        │
# │  DO NOT USE to reset ETL data       → use install.sh        │
# └─────────────────────────────────────────────────────────────┘
#
# Usage:
#   sudo bash update.sh              # pulls the branch checked out now
#   sudo bash update.sh LAUMC        # pulls from LAUMC branch
#   sudo bash update.sh LAUMC --no-backup   # skip the database backup (not advised)
#   sudo bash update.sh --rollback   # back to the code that ran before the last update
#   sudo bash update.sh --rollback --with-database
#                                    # ... and the databases as they were before it (loses what
#                                    #     was written since: see scripts/restore.sh)
#
# Backup and rollback (support handover S4, 2026-12-03): when the update brings database
# migrations, scripts/backup.sh takes a backup of every database first; no backup, no update.
# It is a small one (2026-12-07): every table but the rows of the two per-image PACS copies
# (74 of LAUMC's 84 GB), see scripts/backup.sh. Updates without migrations take none.
# The commit that ran before, the new one and the backup are written to .last_deploy (and
# logs/deploys.log), which --rollback reads. The code's version goes in VERSION (footer, /health).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

ROLLBACK=0; WITH_DB=0; NO_BACKUP=0; BRANCH_ARG=""
for a in "$@"; do
    case "$a" in
        --rollback) ROLLBACK=1 ;;
        --with-database) WITH_DB=1 ;;
        --no-backup) NO_BACKUP=1 ;;
        -*) echo "unknown option $a"; exit 2 ;;
        *) BRANCH_ARG="$a" ;;
    esac
done

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'
info()  { echo -e "${CYAN}[INFO]${NC}  $*"; }
ok()    { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; exit 1; }

# Never during the SJH move (scripts/sjh_move.sh writes .sjh_move.pid): recreating the app and
# running migrations under a copy cut two copies short on 2026-11-20.
if [ -f .sjh_move.pid ] && kill -0 "$(cat .sjh_move.pid 2>/dev/null)" 2>/dev/null; then
    error "The SJH move is running (scripts/sjh_move.sh, pid $(cat .sjh_move.pid)). Deploy when it has finished: tail -f $(ls -t logs/sjh_move_*.log 2>/dev/null | head -1)"
fi

BRANCH="${BRANCH_ARG:-$(git rev-parse --abbrev-ref HEAD)}"
export RAYD_DIR="$SCRIPT_DIR"
mkdir -p "$SCRIPT_DIR/logs"
write_version() {
    { echo "$(git rev-parse --short=8 HEAD) $(git log -1 --format=%cd --date=format:%d/%m/%Y)"
      echo "branch $BRANCH, deployed $(date '+%d/%m/%Y %H:%M')"; } > VERSION
}

# ── Fixed credentials (same as install.sh) ────────────────────────────────────
PG_USER="etl_user"
PG_DB="etl_db"

pg_exec() {
    docker exec rayd_db psql -U "$PG_USER" -d "$PG_DB" -c "$1" -q
}

if docker compose version >/dev/null 2>&1; then
    COMPOSE="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
    COMPOSE="docker-compose"
else
    error "Docker Compose not found."
fi

echo ""
echo "=================================================="
echo "        RAYD — Update Script"
echo "=================================================="
echo "  Branch : $BRANCH"
echo "  Site   : $(hostname)"
echo ""

# ──────────────────────────────────────────────────────
# STEP 1: Pull latest code
# ──────────────────────────────────────────────────────
PREV_COMMIT="$(git rev-parse HEAD)"
BACKUP_DIR_USED=""

if [ $ROLLBACK = 1 ]; then
    # ── ROLLBACK: the code (and on request the databases) as before the last update ──
    [ -f .last_deploy ] || error "No update recorded (.last_deploy) — nothing to roll back to."
    LD_PREV="$(sed -n 's/^previous=//p' .last_deploy)"
    LD_NEW="$(sed -n 's/^new=//p' .last_deploy)"
    LD_BACKUP="$(sed -n 's/^backup=//p' .last_deploy)"
    LD_MIGR="$(sed -n 's/^migrations=//p' .last_deploy)"
    LD_WHEN="$(sed -n 's/^when=//p' .last_deploy)"
    git cat-file -e "${LD_PREV}^{commit}" 2>/dev/null || error "The earlier commit $LD_PREV is not in this repository."
    echo "  Last update : $LD_WHEN, $(git log -1 --format='%h %s' "$LD_PREV" | cut -c1-70)"
    echo "                  →  $(git log -1 --format='%h %s' "$LD_NEW" 2>/dev/null | cut -c1-70)"
    echo "  It applied  : ${LD_MIGR:-0} database migration(s)"
    if [ $WITH_DB = 1 ]; then
        [ -n "$LD_BACKUP" ] && [ -d "$LD_BACKUP" ] || error "No backup was taken before that update; roll back the code only (without --with-database)."
        echo "  Databases   : restored from $LD_BACKUP"
        echo "                (everything written since that backup is LOST: HL7 received since, user changes)"
    elif [ "${LD_MIGR:-0}" -gt 0 ]; then
        warn "That update changed the database; the code goes back, the database changes stay."
        warn "This is usually harmless (new tables and columns are ignored by the older code)."
        warn "If the app misbehaves after it: sudo bash update.sh --rollback --with-database"
    fi
    if [ -t 0 ]; then
        read -r -p "  Type ROLLBACK to go on: " answer
        [ "$answer" = ROLLBACK ] || error "Not confirmed; nothing done."
    fi
    info "Step 1/3 — Code back to $(git rev-parse --short=8 "$LD_PREV")..."
    git reset --hard "$LD_PREV" || error "git reset failed."
    if [ $WITH_DB = 1 ]; then
        bash scripts/restore.sh "$LD_BACKUP" --yes || error "The database restore stopped (above). The code is back at $LD_PREV; the databases are as the restore left them (the restore never swaps a database that failed)."
    fi
    write_version
    mv .last_deploy ".last_deploy.rolled_back"
    echo "$(date '+%F %T') ROLLBACK $(git rev-parse --short=8 "$LD_NEW") -> $(git rev-parse --short=8 "$LD_PREV") database=$([ $WITH_DB = 1 ] && echo "restored $LD_BACKUP" || echo kept)" >> logs/deploys.log
    ok "Code back at $(git log --oneline -1 | cut -c1-80)."
else
    info "Step 1/3 — Pulling latest code from '$BRANCH'..."
    git fetch origin || error "git fetch failed. Check remote URL and credentials."

    # Database migrations this update brings: those in the new code not yet recorded as applied.
    PENDING=0
    APPLIED_LIST="$(docker exec rayd_db psql -U "$PG_USER" -d "$PG_DB" -tAc "SELECT name FROM schema_migrations" 2>/dev/null || true)"
    for m in $(git ls-tree --name-only "origin/$BRANCH" migrations/ 2>/dev/null | xargs -n1 basename 2>/dev/null | grep -E '^[0-9].*\.sql$' || true); do
        echo "$APPLIED_LIST" | grep -qxF "$m" || PENDING=$((PENDING+1))
    done
    if [ "$PENDING" -gt 0 ] && [ $NO_BACKUP = 0 ]; then
        info "This update brings $PENDING database migration(s): backup of every database first..."
        bash scripts/backup.sh pre-update || error "The backup failed (above), so nothing was updated. The site is untouched."
        BACKUP_DIR_USED="$(sed -n 2p backups/LAST_OK 2>/dev/null)"
        ok "Backup: $BACKUP_DIR_USED"
    elif [ "$PENDING" -gt 0 ]; then
        warn "$PENDING migration(s) and --no-backup: a rollback can only bring the code back."
    else
        info "No database migration in this update: a rollback needs the code only, no backup taken."
    fi

    git checkout "$BRANCH" || error "git checkout $BRANCH failed."
    git reset --hard "origin/$BRANCH" || error "git reset failed."
    write_version
    if [ "$(git rev-parse HEAD)" != "$PREV_COMMIT" ]; then
        printf 'when=%s\nbranch=%s\nprevious=%s\nnew=%s\nmigrations=%s\nbackup=%s\n' \
            "$(date '+%d/%m/%Y %H:%M')" "$BRANCH" "$PREV_COMMIT" "$(git rev-parse HEAD)" "$PENDING" "$BACKUP_DIR_USED" > .last_deploy
        echo "$(date '+%F %T') UPDATE $(git rev-parse --short=8 "$PREV_COMMIT") -> $(git rev-parse --short=8 HEAD) migrations=$PENDING backup=${BACKUP_DIR_USED:-none}" >> logs/deploys.log
    fi
    ok "Code up to date with '$BRANCH'."
fi

# The nightly backup's cron line, once (scripts/backup.sh install-cron).
if [ ! -f /etc/cron.d/rayd-backup ] && [ "$(id -u)" = 0 ] && [ -d /etc/cron.d ]; then
    bash scripts/backup.sh install-cron && ok "Nightly backup scheduled (02:00, /etc/cron.d/rayd-backup)."
fi

# ──────────────────────────────────────────────────────
# STEP 2: Build new image (old containers keep running)
# ──────────────────────────────────────────────────────
# Build BEFORE stopping anything. If the build fails, set -e aborts the
# script here and the currently-running containers are untouched — site
# stays up and no manual recovery is needed.
info "Step 2/3 — Building new image (site stays up during build)..."

REQ_HASH=$(md5sum requirements.txt 2>/dev/null | awk '{print $1}')
LAST_HASH=$(cat .last_req_hash 2>/dev/null || echo "")
[ "$REQ_HASH" != "$LAST_HASH" ] && info "requirements.txt changed — will reinstall Python packages."

# This multi-service build (rayd-app + rayd-nlp) goes through Compose's
# buildx-bake path by default on newer Compose versions -- confirmed live on
# the LAUMC host by the "load local bake definitions" / "reading from stdin"
# lines in the build log, right before EVERY layer (including apt-get, which
# never changes) rebuilt from scratch on back-to-back runs with zero code
# changes between them and nothing auto-pruning the cache. Forcing the
# classic per-service build path here as the fix for that -- bake's cache
# handling is the one remaining difference from a plain `docker build`, which
# caches normally on this same host/builder.
export COMPOSE_BAKE=false

# The base image first, with a clear message when it cannot be fetched. 19 Nov 2026: the LAUMC
# server had no route to Cloudflare, where Docker Hub's login (auth.docker.io) and its downloads
# live, so every build died after 60 s on "load metadata for python:3.11-slim". The fix is in the
# Docker daemon, not here: /etc/docker/daemon.json lists Google's copy of Docker Hub,
#   "registry-mirrors": ["https://mirror.gcr.io"]
# then `sudo systemctl reload docker` (no container restarts). Docker Hub stays the fallback.
for base in $(grep -hoE '^FROM[[:space:]]+[^[:space:]]+' Dockerfile nlp_worker/Dockerfile | awk '{print $2}' | sort -u); do
    timeout 180 docker pull -q "$base" >/dev/null 2>&1 \
        || error "Cannot fetch the base image $base. If Docker Hub is unreachable from this server, add \"registry-mirrors\": [\"https://mirror.gcr.io\"] to /etc/docker/daemon.json, run: sudo systemctl reload docker, then run update.sh again. The site is untouched."
done
ok "Base images available."

$COMPOSE build       # exits script on failure thanks to set -e; old containers untouched
echo "$REQ_HASH" > .last_req_hash
ok "Build complete."

# Hot-swap to new image. `up -d` recreates only containers whose image
# changed; brief per-container restart only (no full down).
info "Swapping to new image..."
$COMPOSE up -d --remove-orphans

# Wait for DB to be healthy (app health check comes AFTER migrations)
info "Waiting for database..."
WAIT=0
until docker exec rayd_db pg_isready -U "$PG_USER" -d "$PG_DB" -q 2>/dev/null || [ $WAIT -ge 90 ]; do
    sleep 3; WAIT=$((WAIT+3))
done
docker exec rayd_db pg_isready -U "$PG_USER" -d "$PG_DB" -q 2>/dev/null || error "Database not ready. Check: $COMPOSE logs db"
ok "Database ready."

# ──────────────────────────────────────────────────────
# STEP 3: Apply pending migrations
# ──────────────────────────────────────────────────────
info "Step 3/3 — Applying pending migrations..."

# Ensure migration tracking table exists
# NOTE: column is 'name' to match the app's own runner (db_migrations.py). The app
# applies pending migrations at every startup, so the two MUST share one tracking
# schema or they double-apply / error on the wrong column.
pg_exec "
CREATE TABLE IF NOT EXISTS schema_migrations (
    name       VARCHAR(255) PRIMARY KEY,
    applied_at TIMESTAMP DEFAULT now()
);" 2>/dev/null || true

APPLIED=0
SKIPPED=0
FAILED=0

for f in $(ls "$SCRIPT_DIR/migrations"/[0-9]*.sql 2>/dev/null | sort); do
    name=$(basename "$f")

    already=$(docker exec rayd_db psql -U "$PG_USER" -d "$PG_DB" -tAc \
        "SELECT COUNT(*) FROM schema_migrations WHERE name='${name}';" 2>/dev/null || echo "0")

    if [ "${already:-0}" -gt "0" ]; then
        SKIPPED=$((SKIPPED+1))
        continue
    fi

    info "  Applying: $name"
    docker cp "$f" rayd_db:/tmp/rayd_migration.sql
    # Under the app's own migration lock (db_migrations.py, advisory lock 872951064), checked
    # again once held: the new container applies pending migrations at startup too, and on
    # 2026-11-18 both ran 0163 (900k rows) at once, one waiting on the other. Whoever holds the
    # lock applies it; the other then finds it recorded and skips it. psql exiting on an error
    # ends the session, which releases the lock.
    MIGRATION_ERR=$(docker exec -i rayd_db psql -X -v ON_ERROR_STOP=1 -U "$PG_USER" -d "$PG_DB" -qtA 2>&1 <<SQL
SELECT pg_advisory_lock(872951064);
SELECT COUNT(*) = 0 AS pending FROM schema_migrations WHERE name = '${name}' \gset
\if :pending
\i /tmp/rayd_migration.sql
INSERT INTO schema_migrations (name) VALUES ('${name}');
SELECT 'RAYD_APPLIED';
\else
SELECT 'RAYD_ALREADY';
\endif
SELECT pg_advisory_unlock(872951064);
SQL
) && MIGRATION_STATUS=0 || MIGRATION_STATUS=$?
    if [ "$MIGRATION_STATUS" -eq 0 ] && echo "$MIGRATION_ERR" | grep -q 'RAYD_ALREADY'; then
        ok "  Already applied by the app: $name"
        SKIPPED=$((SKIPPED+1))
    elif [ "$MIGRATION_STATUS" -eq 0 ]; then
        ok "  Applied : $name"
        APPLIED=$((APPLIED+1))
    else
        warn "  FAILED  : $name — check manually"
        echo "$MIGRATION_ERR" | sed 's/^/           /'
        FAILED=$((FAILED+1))
    fi
done

if [ $FAILED -gt 0 ]; then
    warn "Migrations: $APPLIED applied, $SKIPPED already done, $FAILED FAILED — review above."
else
    ok "Migrations: $APPLIED applied, $SKIPPED already up to date."
fi

# Restart app after migrations so it picks up any schema changes
if [ $APPLIED -gt 0 ]; then
    info "Restarting app service to apply schema changes..."
    $COMPOSE restart rayd-app
fi

# Health check — curl is installed in the container via Dockerfile
# Each try is capped at 5 s (--max-time): a worker still starting accepts the connection and answers
# nothing, and curl without a cap waited there for ever, so this step hung instead of timing out
# (2026-11-20). When the app does not answer, say why: its last log lines and the database sessions
# waiting on a lock (usually a query the previous container left running), with who blocks them.
info "Waiting for app to respond..."
WAIT=0
until docker exec rayd_service curl -sf --max-time 5 http://localhost:8080/ -o /dev/null 2>/dev/null || [ $WAIT -ge 90 ]; do
    sleep 3; WAIT=$((WAIT+3))
done
if ! docker exec rayd_service curl -sf --max-time 5 http://localhost:8080/ -o /dev/null 2>/dev/null; then
    warn "App did not respond within 90 s. Its last log lines:"
    $COMPOSE logs rayd-app --tail 25 2>&1 | sed 's/^/    /'
    warn "Database sessions waiting on a lock, and the sessions blocking them:"
    docker exec rayd_db psql -X -U "$PG_USER" -d "$PG_DB" -c "SELECT pid, pg_blocking_pids(pid) AS blocked_by, state, (now() - query_start)::interval(0) AS running, LEFT(regexp_replace(query, '\s+', ' ', 'g'), 90) AS query FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND (cardinality(pg_blocking_pids(pid)) > 0 OR pid IN (SELECT unnest(pg_blocking_pids(a.pid)) FROM pg_stat_activity a)) ORDER BY query_start;" 2>&1 | sed 's/^/    /'
    warn "A blocker that is an old report query can be stopped: docker exec rayd_db psql -U $PG_USER -d $PG_DB -c \"SELECT pg_terminate_backend(<pid>);\""
else
    ok "App is responding."
fi

# ──────────────────────────────────────────────────────
# FINAL: Reload nginx so it picks up the new container IP.
# Runs last — after migrations and app restart — so the app
# is fully ready before nginx starts routing traffic to it.
# ──────────────────────────────────────────────────────
info "Reloading nginx..."
$COMPOSE exec -T nginx nginx -s reload 2>/dev/null && ok "nginx reloaded." || warn "nginx reload skipped (not running?)"

# ──────────────────────────────────────────────────────
# CLEANUP: drop dangling images left behind by the rebuild
# ──────────────────────────────────────────────────────
# `$COMPOSE build` re-tags :latest onto a freshly built image; the previous
# image holding that tag becomes dangling (untagged, unreferenced) the
# moment `up -d` swaps containers onto the new one. Left alone these pile up
# on every update.sh run — the nlp-worker image (medspaCy + scikit-learn)
# alone is multiple GB, so a handful of updates can fill the disk.
# `docker image prune -f` (no -a) only removes dangling images — never a
# tagged image or one a container is still using — so it's safe to run
# unconditionally, including on a host that also runs other docker projects.
info "Cleaning up dangling images from the rebuild..."
RECLAIMED=$(docker image prune -f 2>&1 | grep -oE 'Total reclaimed space: .*' || true)
ok "${RECLAIMED:-Total reclaimed space: 0B}"

# Deliberately NOT auto-pruning BuildKit's build cache here (tried twice --
# both `docker builder prune -a -f` and the bare `-f` form ended up wiping
# out the cache the NEXT build needed, regressing this script into
# re-downloading and reinstalling apt/pip packages from scratch on every
# single update, every layer, not just requirements.txt's). Whatever the
# exact semantics are on this Docker/BuildKit version, routinely running it
# here isn't safe. If the cache grows large again (`docker system df` showed
# 75+ GB reclaimable once), clear it manually and deliberately, NOT as part
# of a routine deploy:
#   sudo docker builder prune -f
#
# What IS safe is letting the daemon evict cache on its own: BuildKit's GC
# keeps the most recently used cache up to defaultKeepStorage and drops only
# the oldest beyond it, so the layers the next build needs stay put. That is
# the difference between GC and prune, and why the failures above don't apply
# to it. install.sh configures it on fresh installs; existing hosts predate
# that, so check and tell the operator rather than restarting the docker
# daemon mid-update -- that would bounce every container on the box,
# including this live site, halfway through a deploy.
CACHE_RECLAIMABLE=$(docker system df --format '{{.Type}}\t{{.Reclaimable}}' 2>/dev/null \
    | awk -F'\t' '$1 == "Build Cache" {print $2}' | grep -oE '^[0-9.]+GB' | grep -oE '^[0-9.]+' || true)
if [ -n "${CACHE_RECLAIMABLE:-}" ] && [ "$(printf '%.0f' "$CACHE_RECLAIMABLE" 2>/dev/null || echo 0)" -ge 20 ]; then
    warn "Build cache has ${CACHE_RECLAIMABLE}GB reclaimable."
    if grep -q '"builder"' /etc/docker/daemon.json 2>/dev/null; then
        warn "  BuildKit GC is configured but hasn't caught up yet. To reclaim now:"
        warn "    sudo docker builder prune -f"
    else
        warn "  BuildKit GC is NOT configured on this host, so nothing evicts it."
        warn "  One-off reclaim:  sudo docker builder prune -f"
        warn "  Permanent fix:    add to /etc/docker/daemon.json, then systemctl restart docker"
        warn '                    {"builder": {"gc": {"enabled": true, "defaultKeepStorage": "20GB"}}}'
        warn "  Restart docker OUTSIDE a deploy window — it bounces every container."
    fi
fi

# ──────────────────────────────────────────────────────
# DONE
# ──────────────────────────────────────────────────────
echo ""
echo "=================================================="
echo -e "${GREEN}  RAYD update complete!${NC}"
echo "=================================================="
echo ""
echo "  Branch : $BRANCH  →  $(git log --oneline -1)"
echo "  Logs   : $COMPOSE logs -f"
echo "  Restart: $COMPOSE restart"
echo "  Health : sudo bash scripts/healthcheck.sh"
[ -f .last_deploy ] && echo "  Undo   : sudo bash update.sh --rollback   (add --with-database to restore the databases too)"
echo ""
