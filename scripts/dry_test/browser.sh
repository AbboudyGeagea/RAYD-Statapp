#!/bin/bash
# Plays the patient's browser for scripts/dry_test.sh. Prints PASS/FAIL lines.
# Env: LINK (personal link), or PUSER PPASS (password access); ACC ACC_KEY DRY_USER DRY_PASS MODE (full = also try attacks)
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
if [ -n "${LINK:-}" ]; then
    req "$P/portal"
    [ "$CODE" = 200 ] && ! grep -qi 'type="password"' /tmp/b && pass "the username and password page is off" || fail "the username and password page is off (HTTP $CODE)"
    req -A "WhatsApp/2.23" "$LINK"
    [ "$CODE" = 200 ] && [ -z "$LOC" ] && pass "a chat app's link preview opens nothing" || fail "link preview (HTTP $CODE, went to: ${LOC:-nowhere})"
    req "$P/portal/v/not-a-real-link"
    [ "$CODE" = 404 ] && pass "an unknown link opens nothing" || fail "an unknown link opens nothing (HTTP $CODE)"
    ENTRY=$LINK
else
TOKEN=$(curl -sk -b "$J" -c "$J" "$P/portal" | grep -o 'name="csrf_token" value="[^"]*"' | sed 's/.*value="//;s/"$//')
req -d "csrf_token=$TOKEN&username=$PUSER&password=$PPASS" "$P/portal"
if [ "$CODE" = 302 ] && [[ "$LOC" == */portal/view ]]; then pass "patient $PUSER logs in"; else fail "patient $PUSER logs in (HTTP $CODE)"; exit 0; fi

req "$P/portal/"
[ "$CODE" = 302 ] && [ "$LOC" = /portal ] || fail "/portal/ opens the patient login (HTTP $CODE, went to: ${LOC:-nowhere})"

ENTRY="$P/portal/view"
fi
req "$ENTRY"
if [[ "$LOC" == "$V/_rayd/open?t="* ]]; then pass "$([ -n "${LINK:-}" ] && echo "the personal link, without a login," || echo portal) sends the patient to the viewer port with a one-time ticket"
else fail "portal sends the patient to the viewer port (HTTP $CODE, went to: ${LOC:-nowhere})"; exit 0; fi
TICKET_URL=$LOC

req "$TICKET_URL"
if [ "$CODE" = 302 ] && grep -qi '^set-cookie: rayd_viewer=' /tmp/h; then pass "ticket opens a viewer session"
else fail "ticket opens a viewer session (HTTP $CODE: RAYD could not log in to the PACS)"; exit 0; fi
if grep -qi '^set-cookie: DRYPACS=' /tmp/h && [ "$LOC" = /_rayd/images ]; then pass "RAYD logs in to the PACS server-side and hands over only the opened session"
else fail "RAYD hands over the PACS session (Location: ${LOC:-none})"; exit 0; fi

req "$V/_rayd/images"
SRC=$(grep -o '<iframe src="[^"]*"' /tmp/b | sed 's/^<iframe src="//;s/"$//;s/&amp;/\&/g')
if [ "$CODE" = 200 ] && [[ "$SRC" == /*"$ACC_KEY=$ACC"* ]]; then pass "the viewer opens in a frame: no accession in the address bar"
else fail "the viewer opens in a frame (HTTP $CODE)"; exit 0; fi

VIEWER_URL=$(abs "$SRC")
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
    req -d "x=1" "$VBASE/dry-login"
    [ "$CODE" = 403 ] && pass "nobody can try accounts on the PACS login page" || fail "posting to the PACS login page (HTTP $CODE)"
    req -H "Sec-Fetch-Dest: iframe" "$VBASE/dry-login"
    [ "$CODE" = 200 ] && grep -q "session has ended" /tmp/b && pass "the PACS login page is never shown" || fail "the PACS login page is never shown (HTTP $CODE)"
    req "$VBASE/dry-viewer.js"
    [[ "$LOC" == */portal ]] && pass "signing out closes the viewer session" || fail "signing out closes the viewer session (HTTP $CODE)"
fi
