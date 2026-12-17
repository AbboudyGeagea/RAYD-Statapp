#!/usr/bin/env bash
# dry_test.sh — local dry test of the patient portal before going live.
#
#   sudo bash scripts/dry_test.sh                 # built-in sample order
#   sudo bash scripts/dry_test.sh order.hl7       # also try a real order or SCN message
#
# Runs beside the live install, in throwaway containers on a private Docker
# network: a fresh database, the installed RAYD image, nginx with this folder's
# config, and a fake PACS that accepts your saved PACS Login URL format (server
# replaced, dry-test account). Nothing reaches the real PACS, the RIS or
# WhatsApp; no port is opened; the live containers and database are not
# changed (only read: the saved PACS Login URL). Everything is removed at the end.
#
# Checks:
#   PACS viewer relay — personal link → server-side PACS login → viewer
#     session → viewer opens, all on port 443; tampering refused; the PACS
#     account never reaches the browser.
#   Two sides — the public name has no staff pages, the staff address no patient ones.
#   Personal links — one message per study, retried if it failed, cancellable.
#   HL7 order intake — ORM on port 6661 → ACK → order stored → portal account
#     created; a second order updates the accession, keeps the password; the
#     new patient opens the new study with a username and password.
#   PACS completion (SCN) — the same from a study completion alone; a repeated
#     completion of an older study does not move the account back.
set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
REPO="$(pwd)"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'
info()  { echo -e "${CYAN}[INFO]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; exit 2; }

PASSES=0; FAILS=0
ok()  { echo -e "  ${GREEN}PASS${NC}  $*"; PASSES=$((PASSES+1)); }
bad() { echo -e "  ${RED}FAIL${NC}  $*"; FAILS=$((FAILS+1)); }
note(){ echo -e "        $*"; }
results() {   # PASS/FAIL lines from a helper → counted here
    while IFS= read -r line; do
        case "$line" in
            PASS*) ok  "${line#PASS  }" ;;
            FAIL*) bad "${line#FAIL  }" ;;
            *)     [ -n "$line" ] && note "$line" ;;
        esac
    done
}

[ "$(id -u)" -eq 0 ] || error "Run as root: sudo bash scripts/dry_test.sh"
command -v openssl >/dev/null 2>&1 || error "'openssl' is required: apt-get install -y openssl"
SAMPLE="${1:-}"
if [ -n "$SAMPLE" ]; then
    [ -f "$SAMPLE" ] || error "File not found: $SAMPLE"
fi

PFX=rayddry
NET=${PFX}_net
. scripts/dry_test/stack.sh
stack_find_image
DRY_USER="dry-portal-user"
DRY_PASS='Dry&Pass!42'
export DRY_USER DRY_PASS

cleanup() {
    stack_down
    [ -n "${TMP:-}" ] && rm -rf "$TMP"
}
# One run at a time: a second run's cleanup would remove the first one's containers.
exec 9>/var/lock/rayd_dry_test.lock
flock -n 9 || error "Another dry test is already running on this server."

cleanup   # leftovers of an interrupted run
TMP=$(mktemp -d "${RAYD_DRY_TMPDIR:-/tmp}/rayd_dry.XXXXXX")
trap cleanup EXIT

mkdir -p /opt/rayd/logs
REPORT="/opt/rayd/logs/dry_test_$(date +%Y%m%d_%H%M%S).txt"
exec > >(tee "$REPORT") 2>&1

in_net() { docker run --rm --network $NET "$@"; }

echo "=================================================="
echo "  RAYD dry test — $(date '+%Y-%m-%d %H:%M') — $(hostname)"
echo "=================================================="
info "Testing image: $APP_IMAGE   (the installed code)"

# ── PACS URL format: the saved one, aimed at the fake PACS ────────────────────
LIVE_TPL=$(docker exec rayd_db psql -U etl_user -d etl_db -tAc \
    "SELECT config_value FROM portal_config WHERE config_key = 'pacs_url_template'" 2>/dev/null | tr -d '\r' | head -1)
if [ -n "$LIVE_TPL" ]; then
    TPL=$(printf '%s' "$LIVE_TPL" | sed -E 's#^[A-Za-z]+://[^/?]+#http://dry-pacs#')
    info "PACS URL format: your saved PACS Login URL, server replaced by the fake PACS"
else
    TPL='http://dry-pacs/Portal?user_name={username}&password={password}&accession_number={accession}'
    info "PACS URL format: the standard /Portal format (no PACS Login URL saved yet)"
fi
note "$TPL"
ACC_KEY=$(printf '%s' "$TPL" | grep -oE '[?&][^=&]+=[^&]*\{accession\}' | head -1 | sed -E 's/^[?&]//; s/=.*//')
[ -n "$ACC_KEY" ] || error "The PACS Login URL has no query parameter with {accession}."
export ACC_KEY

# ── 1. Throwaway stack ────────────────────────────────────────────────────────
echo ""
info "Starting the throwaway test stack (first start loads the schema: a few minutes)..."
docker network create --internal $NET >/dev/null || error "Could not create the test network."

stack_db
stack_app
export TPL VIEWER_USER="$DRY_USER" VIEWER_PASS="$DRY_PASS"
stack_settings
docker exec -i ${PFX}_app python3 - <<'PY' || error "Could not prepare the test patient."
import os, psycopg2
from werkzeug.security import generate_password_hash
c = psycopg2.connect(host=os.environ["POSTGRES_HOST"], dbname=os.environ["POSTGRES_DB"],
                     user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])
with c, c.cursor() as cur:
    cur.execute("""INSERT INTO patient_portal_users (mrn, full_name, username, password_hash, accession_number, is_active)
                   VALUES ('DRYMRN100', 'Dry Test Patient', 'DRYMRN100', %s, 'DRYACC100', TRUE)""",
                (generate_password_hash("DryPatient1", method="pbkdf2:sha256"),))
PY
dq "UPDATE portal_config SET config_value = 'https://results.dry.test' WHERE config_key = 'portal_base_url'" >/dev/null
stack_fake_pacs
stack_proxy results.dry.test
ok "test stack is up (database, RAYD, nginx, fake PACS) — private network, no ports opened"

BROWSER=(-v "$REPO/scripts/dry_test/browser.sh:/browser.sh:ro" -e ACC_KEY -e DRY_USER -e DRY_PASS "$APP_IMAGE" bash /browser.sh)
HL7=(-v "$REPO/scripts/dry_test/hl7_send.py:/hl7_send.py:ro" -v "$TMP:/msgs:ro" "$APP_IMAGE" python3 /hl7_send.py rayd-app 6661)

# ── 2. PACS viewer relay ──────────────────────────────────────────────────────
echo ""
echo -e "${CYAN}── PACS viewer relay ──${NC}"
LINK=$(docker exec -i ${PFX}_app python3 - DRYMRN100 < scripts/dry_test/poc_link.py 2>/dev/null | grep -o 'https://[^"]*/r/[A-Za-z0-9_-]*' | head -1)
[ -n "$LINK" ] || bad "a personal link is made for the test patient"
results < <(in_net -e LINK="$LINK" -e ACC=DRYACC100 -e MODE=full "${BROWSER[@]}")
if log_has ${PFX}_pacs "PACS-LOGIN-OK accession=DRYACC100"; then
    ok "the PACS received the login URL from RAYD's server, with the right account and accession"
elif log_has ${PFX}_pacs "PACS-LOGIN-REJECTED"; then
    bad "the fake PACS rejected the login URL RAYD built (check {username}/{password} in the PACS Login URL)"
else
    bad "the PACS never received the login URL"
fi

echo ""
echo -e "${CYAN}── Personal links (WhatsApp replaced by a list) ──${NC}"
results < <(docker exec -i ${PFX}_app python3 - < scripts/dry_test/link_rules.py 2>&1 | grep -E '^(PASS|FAIL)|Error')

# ── 3. HL7 order intake ───────────────────────────────────────────────────────
echo ""
echo -e "${CYAN}── HL7 order intake (port 6661) ──${NC}"
NOW=$(date +%Y%m%d%H%M%S)
orm() {  # orm MSGID ACCESSION → ORM^O01 for test patient DRYMRN200
    printf 'MSH|^~\\&|DRYRIS|DRYHIS|RAYD|RAYD|%s||ORM^O01|%s|P|2.3\r' "$NOW" "$1"
    printf 'PID|||DRYMRN200^^^HIS||DRYTEST^PATIENT||19800101|M|||||+96170000000\r'
    printf 'PV1||O|OPD\r'
    printf 'ORC|NW|PL%s|%s^HIS||SC||||%s\r' "$2" "$2" "$NOW"
    printf 'OBR|1|PL%s|%s^HIS|DRYUS^DRY ULTRASOUND|||%s|||||||||||||||||US\r' "$2" "$2" "$NOW"
}
orm DRYMSG1 DRYACC200 > "$TMP/orm1.hl7"
orm DRYMSG2 DRYACC201 > "$TMP/orm2.hl7"
chmod 644 "$TMP"/*.hl7

ACK=$(in_net "${HL7[@]}" /msgs/orm1.hl7)
[ "$ACK" = AA ] && ok "new order accepted (ACK AA)" || bad "new order accepted (ACK: $ACK)"
sleep 1
[ "$(dq "SELECT COUNT(*) FROM hl7_orders WHERE accession_number = 'DRYACC200'")" -ge 1 ] 2>/dev/null \
    && ok "order stored" || bad "order stored in hl7_orders"
ACCT=$(dq "SELECT full_name || '|' || COALESCE(phone, '') || '|' || accession_number FROM patient_portal_users WHERE mrn = 'DRYMRN200'")
if [ "$ACCT" = "PATIENT DRYTEST|+96170000000|DRYACC200" ]; then
    ok "portal account created: username DRYMRN200, name, phone and accession read from the order"
else
    bad "portal account created from the order (got: ${ACCT:-no account})"
fi
note "WhatsApp: Twilio is not configured in the dry test, so no message was sent (as intended)."
HASH1=$(dq "SELECT password_hash FROM patient_portal_users WHERE mrn = 'DRYMRN200'")

ACK=$(in_net "${HL7[@]}" /msgs/orm2.hl7)
[ "$ACK" = AA ] && ok "second order for the same patient accepted (ACK AA)" || bad "second order accepted (ACK: $ACK)"
sleep 1
[ "$(dq "SELECT accession_number FROM patient_portal_users WHERE mrn = 'DRYMRN200'")" = DRYACC201 ] \
    && ok "the account now points to the new accession" || bad "the account points to the new accession"
[ -n "$HASH1" ] && [ "$(dq "SELECT password_hash FROM patient_portal_users WHERE mrn = 'DRYMRN200'")" = "$HASH1" ] \
    && ok "the patient's password is unchanged (no new WhatsApp)" || bad "the patient's password stayed unchanged"

# The patient created by HL7 opens their new study (password set here, as WhatsApp would have sent one).
docker exec ${PFX}_app python3 -c "
import os, psycopg2; from werkzeug.security import generate_password_hash
c = psycopg2.connect(host=os.environ['POSTGRES_HOST'], dbname=os.environ['POSTGRES_DB'], user=os.environ['POSTGRES_USER'], password=os.environ['POSTGRES_PASSWORD'])
with c, c.cursor() as cur: cur.execute(\"UPDATE patient_portal_users SET password_hash = %s WHERE mrn = 'DRYMRN200'\", (generate_password_hash('DryPatient2', method='pbkdf2:sha256'),))
" >/dev/null 2>&1
dq "UPDATE portal_config SET config_value = 'password' WHERE config_key = 'patient_access'" >/dev/null
echo -e "  ${CYAN}The HL7 patient opens the study, with Patient Access set to username and password:${NC}"
results < <(in_net -e PUSER=DRYMRN200 -e PPASS=DryPatient2 -e ACC=DRYACC201 -e MODE=flow "${BROWSER[@]}")
dq "UPDATE portal_config SET config_value = 'link' WHERE config_key = 'patient_access'" >/dev/null

# ── 4. PACS study completion (SCN) ────────────────────────────────────────────
echo ""
echo -e "${CYAN}── PACS study completion (SCN, port 6661) ──${NC}"
scn() {  # scn MSGID ACCESSION [PHONE] → completion for test patient DRYMRN300
    printf 'MSH|^~\\&|DRYPACS|SITE|RAYD|RAYD|%s||ORM^O01|%s|P|2.3\r' "$NOW" "$1"
    printf 'PID|||DRYMRN300^^^PACS||DRYSCN^PATIENT||19800101|F|||||%s\r' "${3:-}"
    printf 'ORC|SC||%s^PACS||CM\r' "$2"
    printf 'OBR|1||%s^PACS|DRYCT^DRY CT|||%s|||||||||||||||||CT\r' "$2" "$NOW"
}
send_scn() { scn "$@" > "$TMP/scn.hl7"; chmod 644 "$TMP/scn.hl7"; ACK=$(in_net "${HL7[@]}" /msgs/scn.hl7); sleep 1; }
scn_acct() { dq "SELECT full_name || '|' || COALESCE(phone, '') || '|' || COALESCE(accession_number, '') FROM patient_portal_users WHERE mrn = 'DRYMRN300'"; }

send_scn DRYSCN1 DRYACC300 +96170000300
[ "$ACK" = AA ] && ok "completion accepted (ACK AA)" || bad "completion accepted (ACK: $ACK)"
[ "$(scn_acct)" = "PATIENT DRYSCN|+96170000300|DRYACC300" ] \
    && ok "portal account created from the completion alone (no RIS order)" || bad "portal account from the completion (got: $(scn_acct))"
HASH1=$(dq "SELECT password_hash FROM patient_portal_users WHERE mrn = 'DRYMRN300'")
send_scn DRYSCN2 DRYACC301
[ "$(scn_acct)" = "PATIENT DRYSCN|+96170000300|DRYACC301" ] \
    && ok "a new study moves the account to it (phone kept when the message has none)" || bad "new study on the account (got: $(scn_acct))"
send_scn DRYSCN3 DRYACC300
[ "$(scn_acct)" = "PATIENT DRYSCN|+96170000300|DRYACC301" ] \
    && ok "a repeated completion of the older study does not move the account back" || bad "repeated completion (got: $(scn_acct))"
[ -n "$HASH1" ] && [ "$(dq "SELECT password_hash FROM patient_portal_users WHERE mrn = 'DRYMRN300'")" = "$HASH1" ] \
    && ok "the password never changed" || bad "the password never changed"

# ── 5. Your own sample message (optional) ───────────────────────────────────────
if [ -n "$SAMPLE" ]; then
    echo ""
    echo -e "${CYAN}── Your sample message: $(basename "$SAMPLE") ──${NC}"
    note "(it goes only into the throwaway database, which is deleted at the end)"
    cp "$SAMPLE" "$TMP/sample.hl7"; chmod 644 "$TMP/sample.hl7"
    BEFORE=$(dq "SELECT COALESCE(MAX(id), 0) FROM patient_portal_users")
    ACK=$(in_net "${HL7[@]}" /msgs/sample.hl7)
    [ "$ACK" = AA ] && ok "your message accepted (ACK AA)" || bad "your message accepted (ACK: $ACK)"
    sleep 1
    ROW=$(dq "SELECT mrn || ' | ' || COALESCE(full_name, '—') || ' | ' || COALESCE(phone, 'no phone') || ' | ' || COALESCE(accession_number, 'no accession') FROM patient_portal_users WHERE id > $BEFORE ORDER BY id DESC LIMIT 1")
    if [ -n "$ROW" ]; then
        ok "portal account created from your message"
        note "MRN | name | phone | accession:  $ROW"
        [[ "$ROW" == *"no phone"* ]] && note "${YELLOW}No phone in PID-13: this patient would not receive a link by WhatsApp.${NC}"
        [[ "$ROW" == *"no accession"* ]] && bad "no accession in ORC-3 / OBR-3: the viewer could not open a study"
    else
        HOOKERR=$(dq "SELECT error_message FROM portal_failed_hooks ORDER BY id DESC LIMIT 1")
        bad "no portal account was created from your message${HOOKERR:+ — $HOOKERR}"
        note "Common causes: not an ORM^O01, or no MRN in PID-3."
    fi
fi

# ── Result ────────────────────────────────────────────────────────────────────
echo ""
if [ $FAILS -gt 0 ]; then
    echo -e "${CYAN}── Details for the failures ──${NC}"
    echo "  RAYD (test) errors:"; docker logs ${PFX}_app 2>&1 | grep -aE '\[ERROR\]|Traceback|Error:' | grep -v migrations | tail -8 | cut -c1-200 | sed 's/^/    /'
    echo "  nginx (test) errors:"; docker logs ${PFX}_proxy 2>&1 | grep -aE '\[(error|crit|emerg)\]' | tail -5 | cut -c1-200 | sed 's/^/    /'
    echo "  fake PACS received:"; docker logs ${PFX}_pacs 2>&1 | grep -a 'PACS-' | sed -E 's/(password|pass|pwd)=[^&]*/\1=<hidden>/Ig' | tail -8 | cut -c1-200 | sed 's/^/    /'
    echo ""
fi
echo "=================================================="
if [ $FAILS -eq 0 ]; then
    echo -e "  ${GREEN}DRY TEST PASSED${NC} — $PASSES checks"
else
    echo -e "  ${RED}DRY TEST FAILED${NC} — $FAILS of $((PASSES+FAILS)) checks failed"
fi
echo "  Report: $REPORT"
echo "  The test stack has been removed; the live install was not touched."
echo "=================================================="
[ $FAILS -eq 0 ]
