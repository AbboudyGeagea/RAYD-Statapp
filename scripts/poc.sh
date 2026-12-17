#!/usr/bin/env bash
# poc.sh — live demo of the patient portal, full cycle, without WhatsApp.
#
#   sudo bash scripts/poc.sh              test patients + built-in demo viewer (fully offline)
#   sudo bash scripts/poc.sh viewer       test patient + your REAL PACS viewer (asks for its address)
#   sudo bash scripts/poc.sh scn ACCESSION MRN 'FAMILY^GIVEN'     complete another study
#   sudo bash scripts/poc.sh report       what the browser did (after logging in with one)
#   sudo bash scripts/poc.sh probe        how the PACS answers the viewer link (if it asks for a login)
#   sudo bash scripts/poc.sh stop         remove the POC
#
# Cycle: simulated PACS completion (SCN) → RAYD creates the account → the login
# is shown here instead of sent → patient logs in → RAYD opens the viewer.
#
# Runs beside the live install in its own containers, with its own database, on
# ports 9443 (portal) and 9444 (viewer). The live system is not used or changed.
# Twilio is not configured in it, so it cannot message anyone. Use a TEST
# accession: whoever has the printed login can open that study.
#
# Unattended: POC_VIEWER_URL, POC_VIEWER_USER, POC_VIEWER_PASS, POC_ACCESSION, POC_MRN
# answer the questions; POC_HOST, POC_PORT, POC_VIEWER_PORT set the address.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
REPO="$(pwd)"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'
info()  { echo -e "${CYAN}[INFO]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; exit 2; }

PFX=raydpoc
NET=${PFX}_net
TMP="${RAYD_DRY_TMPDIR:-/opt/rayd}/poc"
PORT="${POC_PORT:-9443}"; VPORT="${POC_VIEWER_PORT:-9444}"
. scripts/dry_test/stack.sh

[ "$(id -u)" -eq 0 ] || error "Run as root: sudo bash scripts/poc.sh"
command -v openssl >/dev/null 2>&1 || error "'openssl' is required: apt-get install -y openssl"

MODE="${1:-demo}"

json() { docker exec -i ${PFX}_app python3 -c "import json,sys; print(json.load(sys.stdin)['$1'])"; }

complete_study() {   # ACCESSION MRN NAME → SCN, account, login; sets LOGIN_PASS
    local acc=$1 mrn=$2 name=$3 now ack login
    [[ "$acc$mrn$name" != *[\|~\&\\]* ]] || error "Accession, MRN and name cannot contain | ~ & or \\"
    now=$(date +%Y%m%d%H%M%S)
    ack=$(printf 'MSH|^~\\&|POCPACS|SITE|RAYD|RAYD|%s||ORM^O01|POC%s|P|2.3\rPID|||%s^^^PACS||%s||19800101|F\rORC|SC||%s^PACS||CM\rOBR|1||%s^PACS|POC^POC STUDY|||%s|||||||||||||||||CT\r' \
            "$now" "$now" "$mrn" "$name" "$acc" "$acc" "$now" \
          | docker exec -i ${PFX}_app python3 /app/scripts/dry_test/hl7_send.py localhost 6661 /dev/stdin)
    [ "$ack" = AA ] || error "RAYD did not accept the completion message (ACK: $ack)."
    login=$(docker exec -i ${PFX}_app python3 - "$mrn" < scripts/dry_test/poc_login.py) \
        || error "No account was created. The installed RAYD may be older than this script: sudo bash update.sh"
    LOGIN_PASS=$(json password <<<"$login")
    echo ""
    echo -e "  ${GREEN}Study completed:${NC} accession $acc, $(json name <<<"$login")"
    echo -e "    Username: ${YELLOW}${mrn}${NC}"
    echo -e "    Password: ${YELLOW}${LOGIN_PASS}${NC}"
    echo    "    WhatsApp would send (nothing is sent):"
    echo    "      $(json message <<<"$login")"
}

case "$MODE" in
    stop)
        stack_down; rm -rf "$TMP"
        echo "POC removed. The live install was not touched."; exit 0 ;;
    scn)
        [ $# -eq 4 ] || error "Usage: sudo bash scripts/poc.sh scn ACCESSION MRN 'FAMILY^GIVEN'"
        docker ps --format '{{.Names}}' | grep -qx ${PFX}_app || error "The POC is not running. Start it: sudo bash scripts/poc.sh"
        complete_study "$2" "$3" "$4"; echo ""; exit 0 ;;
    report)
        docker ps --format '{{.Names}}' | grep -qx ${PFX}_app || error "The POC is not running. Start it: sudo bash scripts/poc.sh viewer"
        docker logs ${PFX}_proxy 2>/dev/null | docker exec -i ${PFX}_app python3 /app/scripts/dry_test/poc_report.py
        docker logs ${PFX}_app 2>&1 | grep -E "PACS login failed|naming another" | tail -3
        exit 0 ;;
    probe)
        docker ps --format '{{.Names}}' | grep -qx ${PFX}_app || error "The POC is not running. Start it: sudo bash scripts/poc.sh viewer"
        docker exec ${PFX}_app python3 /app/scripts/dry_test/pacs_probe.py
        exit $? ;;
    demo|viewer) ;;
    *) error "Unknown option '$MODE'. Use: (nothing), viewer, scn, report, probe or stop." ;;
esac

stack_find_image
HOST="${POC_HOST:-$(hostname -I 2>/dev/null | awk '{print $1}')}"
[[ "$HOST" =~ ^[A-Za-z0-9.-]+$ ]] || error "Could not find this server's address. Run with: sudo POC_HOST=<server ip> bash scripts/poc.sh"

if [ "$MODE" = viewer ]; then
    URL="${POC_VIEWER_URL:-}"; VIEWER_USER="${POC_VIEWER_USER:-}"; VIEWER_PASS="${POC_VIEWER_PASS:-}"; ACC="${POC_ACCESSION:-}"; MRN="${POC_MRN:-}"
    [ -n "$URL" ]         || read -r    -p "  Viewer address (IP or https://server/Portal): " URL
    # RAYD's own address here would make it log in to its own login page.
    V="${URL#*://}"; V="${V%%[/?]*}"; VNAME="${V%%:*}"
    if [[ " $HOST localhost 127.0.0.1 $(hostname -I 2>/dev/null) " == *" $VNAME "* ]] \
       && [[ " $VNAME $VNAME:80 $VNAME:443 $VNAME:8443 $VNAME:$PORT $VNAME:$VPORT " == *" $V "* ]]; then
        error "$VNAME is this RAYD server. Enter the address of the PACS viewer."
    fi
    [ -n "$VIEWER_USER" ] || read -r    -p "  Viewer username: " VIEWER_USER
    [ -n "$VIEWER_PASS" ] || { read -r -s -p "  Viewer password (not shown): " VIEWER_PASS; echo; }
    [ -n "$ACC" ]         || read -r    -p "  Accession of a TEST study that exists in this PACS: " ACC
    [ -n "$MRN" ]         || read -r    -p "  Patient ID of that study: " MRN
    [ -n "$URL" ] && [ -n "$ACC" ] && [ -n "$MRN" ] || error "The viewer address, a test accession and its patient ID are required."
    if [[ "$URL" != *://* ]]; then
        info "Looking for the viewer at ${URL%%/*}..."
        SCHEME=$(docker run --rm -i "$APP_IMAGE" python3 - "${URL%%/*}" < scripts/dry_test/find_viewer.py) \
            || error "No web server answers at ${URL%%/*}, neither https nor http, from this server. Check the address, the VPN and the firewall."
        URL="$SCHEME://$URL"
    fi
    if [[ "$URL" != *\?* ]]; then
        URL="${URL%/}"
        [[ "${URL#*://}" == */* ]] || URL="$URL/Portal"
        URL="$URL?user_name={username}&password={password}&accession_number={accession}"
    fi
    info "Viewer address: ${URL%%\?*}"
    [[ "$URL" == *"{accession}"* ]] || error "The viewer address must contain {accession}, or be just the server name."
    TPL="$URL"
else
    TPL='http://dry-pacs/Portal?user_name={username}&password={password}&accession_number={accession}'
    VIEWER_USER="poc-viewer"; VIEWER_PASS='Poc&Viewer!42'
fi
export TPL VIEWER_USER VIEWER_PASS
export PORTAL_URL="https://$HOST:$PORT" VIEWER_URL_PUBLIC="https://$HOST:$VPORT"
PORTAL_PORT=$PORT

stack_down; rm -rf "$TMP"; mkdir -p "$TMP" || error "Could not create $TMP"
info "Starting the POC (a few minutes)..."
docker network create $NET >/dev/null || error "Could not create the POC network."
stack_db
stack_app
stack_settings
[ "$MODE" = demo ] && stack_fake_pacs
stack_proxy "$HOST" -p "$PORT:443" -p "$VPORT:8443"
info "Viewer: $([ "$MODE" = demo ] && echo 'built-in demo viewer, synthetic image' || echo "$TPL")"

if [ "$MODE" = demo ]; then
    complete_study DEMO-CT-1001 DEMO001 'HADDAD^MAYA'
    complete_study DEMO-MR-1002 DEMO002 'SALEH^KARIM'
    CHECK_USER=DEMO003
    complete_study DEMO-XR-1003 DEMO003 'NASR^LINA'
else
    CHECK_USER="$MRN"
    complete_study "$ACC" "$MRN" 'TEST^PATIENT'
fi

echo ""
info "Walking the full cycle as patient $CHECK_USER..."
docker exec -i -e PORTAL_URL -e VIEWER_URL_PUBLIC -e TPL -e VIEWER_PASS -e PUSER="$CHECK_USER" -e PPASS="$LOGIN_PASS" \
    ${PFX}_app python3 - < scripts/dry_test/poc_check.py
RESULT=$?
[ $RESULT -eq 0 ] || docker logs ${PFX}_app 2>&1 | grep "PACS login failed" | tail -2

echo ""
echo "=================================================="
[ $RESULT -eq 0 ] && echo -e "  ${GREEN}POC READY${NC}" || echo -e "  ${RED}POC STARTED, BUT THE CYCLE FAILED${NC} (see FAIL above)"
echo "  Open in a private window:  $PORTAL_URL/portal"
echo "  Accept the certificate warning (also once for port $VPORT)."
echo "  Another study:  sudo bash scripts/poc.sh scn ACCESSION MRN 'FAMILY^GIVEN'"
echo "  If the images do not open:  sudo bash scripts/poc.sh report"
echo "  Remove it:      sudo bash scripts/poc.sh stop"
echo "=================================================="
exit $RESULT
