#!/usr/bin/env bash
# fix_portal_license.sh — put a PortalSA install back in portal-only mode.
#
# Symptom: staff land on /admin/dashboard with "Internal Server Error", and the
# app log shows ETL jobs failing on missing tables (adapter_mappings, ...).
# Cause: the app found no readable "portal" license at startup, so it fell back
# to the full (enterprise) product, whose pages need PACS/ETL tables that a
# portal install does not have.
#
# Run on the server, from the repository directory:
#   sudo bash scripts/fix_portal_license.sh
#
# Changes only the license row (the old value is backed up under /opt/rayd/logs)
# and restarts the app container. Users, patients and settings are untouched.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'
info()  { echo -e "${CYAN}[INFO]${NC}  $*"; }
ok()    { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; exit 1; }

PG_USER="etl_user"; PG_DB="etl_db"
psql_q() { docker exec rayd_db psql -U "$PG_USER" -d "$PG_DB" -v ON_ERROR_STOP=1 -q "$@"; }

[ "$(id -u)" -eq 0 ] || error "Run as root: sudo bash scripts/fix_portal_license.sh"
if docker compose version >/dev/null 2>&1; then COMPOSE="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then COMPOSE="docker-compose"
else error "Docker Compose not found."; fi
docker ps --format '{{.Names}}' | grep -qx rayd_db      || error "rayd_db is not running. Start it: sudo $COMPOSE up -d"
docker ps --format '{{.Names}}' | grep -qx rayd_service || error "rayd_service is not running. Start it: sudo $COMPOSE up -d"

# ── 1. What the app runs as now, and what the database holds ──────────────────
info "Before:"
echo "  App started as : $(docker logs rayd_service 2>&1 | grep -a 'License tier' | tail -1 | sed 's/.*License tier/License tier/' || true)"
DB_TIER=$(psql_q -tAc "SELECT COALESCE(value::json->>'tier', '(no tier field)') FROM settings WHERE key = 'license'" 2>/dev/null || echo "(unreadable)")
echo "  Database holds : ${DB_TIER:-NO LICENSE ROW}"

# ── 2. Back up the old value ──────────────────────────────────────────────────
mkdir -p /opt/rayd/logs
BACKUP="/opt/rayd/logs/license_backup_$(date +%Y%m%d_%H%M%S).txt"
psql_q -tAc "SELECT value FROM settings WHERE key = 'license'" > "$BACKUP" 2>/dev/null || true
ok "Old license value saved to $BACKUP"

# ── 3. Write the portal license (same as install.sh) ──────────────────────────
psql_q -c "ALTER TABLE public.settings ALTER COLUMN key TYPE TEXT, ALTER COLUMN value TYPE TEXT;"
LICENSE_JSON='{"tier":"portal","reports":[],"export":false,"adapter_mapper":false,"hl7_orders":false,"oru_analytics":false,"custom_reports":false,"cd_print":false,"er_dashboard":false,"capacity_ladder":false,"saved_reports":false,"super_report":false,"referring_intel":false,"financial":false,"scheduling":false,"live_feed":false,"patient_portal":true,"ai_report":false,"max_users":0,"max_sessions":0,"expires":"","max_studies_per_report":0}'
psql_q -c "INSERT INTO settings (key, value) VALUES ('license', '${LICENSE_JSON}') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;"
psql_q -c "INSERT INTO settings (key, value) VALUES ('demo_mode', 'false') ON CONFLICT (key) DO UPDATE SET value = 'false';"
ok "License set to: patient portal only."

# ── 4. Restart the app (it reads the license once, at startup) ────────────────
START=$(date -u +%Y-%m-%dT%H:%M:%SZ)
info "Restarting the app..."
$COMPOSE restart rayd-app </dev/null
W=0
until docker exec rayd_service curl -sf http://localhost:8080/health -o /dev/null 2>/dev/null || [ $W -ge 120 ]; do
    sleep 3; W=$((W+3))
done
docker exec rayd_service curl -sf http://localhost:8080/health -o /dev/null 2>/dev/null \
    || error "App did not come back. Run: sudo bash scripts/diagnose.sh"
$COMPOSE exec -T nginx nginx -s reload </dev/null 2>/dev/null || true
ok "App is up."

# ── 5. Confirm ────────────────────────────────────────────────────────────────
sleep 2
TIER_LINE=$(docker logs --since "$START" rayd_service 2>&1 | grep -a 'License tier' | tail -1 || true)
HOST_IP=$(hostname -I 2>/dev/null | awk '{print $1}')
echo ""
if echo "$TIER_LINE" | grep -q "License tier: portal"; then
    echo "=================================================="
    echo -e "${GREEN}  Portal-only mode is back${NC}"
    echo "=================================================="
    echo "  Log in again: https://${HOST_IP:-<server-ip>}/login"
    echo "  Staff now land on Patient Portal → Patients."
else
    warn "The app did not report 'License tier: portal' after restart."
    echo "  It logged: ${TIER_LINE:-nothing}"
    echo "  Run: sudo bash scripts/diagnose.sh   and send a screenshot."
fi
echo ""
