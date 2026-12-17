#!/bin/bash
# Plays the patient's browser for scripts/dry_test.sh. Prints PASS/FAIL lines.
# Env: PUSER PPASS ACC ACC_KEY DRY_USER DRY_PASS MODE (full = also try attacks)
J=/tmp/jar; SEEN=/tmp/seen; : > "$SEEN"; rm -f "$J"
P=https://rayd-proxy; V=https://rayd-proxy:8443

pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; }
req() {   # one request, no redirect following; sets CODE and LOC; keeps all the browser saw
    curl -sk -A "Mozilla/5.0 (dry test)" -b "$J" -c "$J" -D /tmp/h -o /tmp/b "$@"
    cat /tmp/h /tmp/b >> "$SEEN"
    CODE=$(awk 'NR==1{print $2}' /tmp/h)
    LOC=$(grep -i '^location:' /tmp/h | head -1 | cut -d' ' -f2- | tr -d '\r')
}
abs() { [[ "$1" == /* ]] && echo "$V$1" || echo "$1"; }

# ── Patient flow ──────────────────────────────────────────────────────────────
TOKEN=$(curl -sk -b "$J" -c "$J" "$P/portal" | grep -o 'name="csrf_token" value="[^"]*"' | sed 's/.*value="//;s/"$//')
req -d "csrf_token=$TOKEN&username=$PUSER&password=$PPASS" "$P/portal"
if [ "$CODE" = 302 ] && [[ "$LOC" == */portal/view ]]; then pass "patient $PUSER logs in"; else fail "patient $PUSER logs in (HTTP $CODE)"; exit 0; fi

req "$P/portal/"
[ "$CODE" = 302 ] && [ "$LOC" = /portal ] || fail "/portal/ opens the patient login (HTTP $CODE, went to: ${LOC:-nowhere})"

req "$P/portal/view"
if [[ "$LOC" == "$V/_rayd/open?t="* ]]; then pass "portal sends the patient to the viewer port with a one-time ticket"
else fail "portal sends the patient to the viewer port (HTTP $CODE, went to: ${LOC:-nowhere})"; exit 0; fi
TICKET_URL=$LOC

req "$TICKET_URL"
if [ "$CODE" = 302 ] && grep -qi '^set-cookie: rayd_viewer=' /tmp/h; then pass "ticket opens a viewer session"
else fail "ticket opens a viewer session (HTTP $CODE: RAYD could not log in to the PACS)"; exit 0; fi
if grep -qi '^set-cookie: DRYPACS=' /tmp/h && [[ "$LOC" == /*"$ACC_KEY=$ACC"* ]]; then pass "RAYD logs in to the PACS server-side and hands over only the opened session"
else fail "RAYD hands over the PACS session (Location: ${LOC:-none})"; exit 0; fi

VIEWER_URL=$(abs "$LOC")
req "$VIEWER_URL"
if [ "$CODE" = 200 ] && grep -q "DRY-VIEWER-OK accession=$ACC" /tmp/b; then pass "viewer opens study $ACC"
else fail "viewer opens study $ACC (HTTP $CODE)"; fi

VBASE="${VIEWER_URL%%\?*}"; VBASE="${VBASE%/*}"
req -H "Origin: $V" -H "Referer: $VIEWER_URL" "$VBASE/dry-viewer.js"
[ "$CODE" = 200 ] && pass "viewer files load through RAYD" || fail "viewer files load through RAYD (HTTP $CODE)"

# ── Attacks ───────────────────────────────────────────────────────────────────
if [ "$MODE" = full ]; then
    req "$VBASE/dry-viewer.html?$ACC_KEY=OTHER999"
    [ "$CODE" = 403 ] && pass "asking for another accession is refused" || fail "asking for another accession is refused (HTTP $CODE)"

    req -H "Origin: https://other.example" "$VBASE/dry-viewer.js"
    [ "$CODE" = 403 ] && pass "a request from another site's page is refused by the PACS" || fail "a request from another site's page is refused (HTTP $CODE)"

    req "$TICKET_URL"
    [[ "$LOC" == */portal ]] && pass "a used ticket does not open the viewer again" || fail "a used ticket is refused (HTTP $CODE)"

    C=$(curl -sk -o /dev/null -w '%{http_code} %{redirect_url}' "$VBASE/dry-viewer.js")
    [[ "$C" == "302 "*"/portal" ]] && pass "the viewer port refuses a browser without a session" || fail "viewer port without a session ($C)"

    req -H "X-Rayd-Auth-Request: 1" "$P/portal/viewer-auth"
    [ "$CODE" = 404 ] && pass "the internal viewer check is closed on the portal port" || fail "internal viewer check on 443 (HTTP $CODE)"
    req "$P/portal/viewer-page"
    [ "$CODE" = 404 ] && pass "the internal viewer page is closed on the portal port" || fail "internal viewer page on 443 (HTTP $CODE)"
    req "$V/_rayd/auth"
    [ "$CODE" = 404 ] && pass "the internal viewer check is closed on the viewer port" || fail "internal viewer check on 8443 (HTTP $CODE)"
fi

# ── The point of it all ───────────────────────────────────────────────────────
ENC_PASS=$(python3 -c 'import sys,urllib.parse;print(urllib.parse.quote(sys.argv[1],safe=""))' "$DRY_PASS")
if grep -aqF -e "$DRY_PASS" -e "$ENC_PASS" -e "$DRY_USER" "$SEEN"; then
    fail "the PACS account reached the browser"
else
    pass "the PACS username and password never reached the browser"
fi

if [ "$MODE" = full ]; then
    req "$P/portal/logout"
    req "$VBASE/dry-viewer.js"
    [[ "$LOC" == */portal ]] && pass "logout closes the viewer session" || fail "logout closes the viewer session (HTTP $CODE)"
fi
