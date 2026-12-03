#!/usr/bin/env bash
# diagnose.sh — find out why RAYD shows "Internal Server Error".
#
#   1. In the browser, open the page that fails (so the error is fresh).
#   2. On the server, from the repository directory:
#        sudo bash scripts/diagnose.sh
#
# Prints the latest error on one screen and saves the full report to
# /opt/rayd/logs/diagnose_<date>.txt. Reads only: changes nothing.
set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'
section() { echo ""; echo -e "${CYAN}── $* ──${NC}"; }

[ "$(id -u)" -eq 0 ] || { echo "Run as root: sudo bash scripts/diagnose.sh"; exit 1; }

mkdir -p /opt/rayd/logs
REPORT="/opt/rayd/logs/diagnose_$(date +%Y%m%d_%H%M%S).txt"
exec > >(tee "$REPORT") 2>&1

PG="docker exec rayd_db psql -U etl_user -d etl_db"
SINCE="${1:-6h}"

# Prints the most recent Python traceback: its header and its last lines,
# which name the failing file and the actual error.
last_traceback() {
    awk '
        { line[NR] = $0 }
        /Traceback \(most recent call last\)/ { tb = NR }
        END {
            if (!tb) exit 1
            s = tb
            if (tb > 1 && line[tb-1] ~ /Exception on/) s = tb - 1
            e = NR
            for (i = tb + 1; i <= NR; i++)
                if (line[i] ~ /^\[?[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][ T][0-9][0-9]:[0-9][0-9]/) { e = i - 1; break }
            print line[s]
            if (s != tb) print line[tb]
            from = e - 16
            if (from <= tb) from = tb + 1
            else print "    ... (start of traceback cut, full text in the app log file)"
            for (i = from; i <= e; i++) print line[i]
        }'
}

echo "=================================================="
echo "  RAYD diagnosis — $(date '+%Y-%m-%d %H:%M:%S') — $(hostname)"
echo "=================================================="

section "Code"
echo "  Branch: $(git rev-parse --abbrev-ref HEAD 2>/dev/null)   Commit: $(git log --oneline -1 2>/dev/null)"

section "Containers"
docker ps -a --filter "name=rayd_" --format "  {{.Names}}\t{{.Status}}"

section "App health"
CODE=$(docker exec rayd_service curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/health 2>/dev/null || echo "no answer")
[ "$CODE" = "200" ] && echo -e "  ${GREEN}/health answers 200${NC}" || echo -e "  ${RED}/health answers: ${CODE}${NC}"
echo "  $(docker logs rayd_service 2>&1 | grep -a 'License tier' | tail -1)"

APP_LOG=$(docker logs --since "$SINCE" rayd_service 2>&1)

section "Latest error in the app (last $SINCE)"
if TB=$(printf '%s\n' "$APP_LOG" | last_traceback); then
    echo -e "${RED}${TB}${NC}"
else
    echo -e "  ${GREEN}No Python traceback in the app log.${NC}"
fi

section "Last ERROR lines in the app"
ERRS=$(printf '%s\n' "$APP_LOG" | grep -aE '\[ERROR\]|\[CRITICAL\]|WORKER TIMEOUT|Worker .* (died|exited)' | tail -8)
[ -n "$ERRS" ] && echo "$ERRS" | cut -c1-220 || echo "  none"

section "Database errors (last $SINCE)"
DBERR=$(docker logs --since "$SINCE" rayd_db 2>&1 | grep -aE 'ERROR:|FATAL:' | tail -8)
[ -n "$DBERR" ] && echo "$DBERR" | cut -c1-220 || echo "  none"

section "nginx errors (last $SINCE)"
NGERR=$(docker logs --since "$SINCE" rayd_proxy 2>&1 | grep -aE '\[(error|crit|alert|emerg)\]' | tail -5)
[ -n "$NGERR" ] && echo "$NGERR" | cut -c1-220 || echo "  none"

section "Migrations not applied"
APPLIED=$($PG -tAc "SELECT name FROM schema_migrations" 2>/dev/null)
MISSING=0
for f in migrations/[0-9]*.sql; do
    n=$(basename "$f")
    if ! grep -qxF "$n" <<<"$APPLIED"; then echo -e "  ${YELLOW}${n}${NC}"; MISSING=$((MISSING+1)); fi
done
[ "$MISSING" -eq 0 ] && echo "  none — all applied"

section "Staff accounts"
$PG -c "SELECT username, role, status, must_change_password FROM users ORDER BY id;" 2>&1 | sed 's/^/  /'

# Full app log of the period, in its own file (not on screen).
APPLOG_FILE="${REPORT%.txt}_applog.txt"
printf '%s\n' "$APP_LOG" > "$APPLOG_FILE"

echo ""
echo "=================================================="
echo "  Report:   $REPORT"
echo "  App log:  $APPLOG_FILE"
echo "  Send a screenshot or photo of this screen."
echo "=================================================="
