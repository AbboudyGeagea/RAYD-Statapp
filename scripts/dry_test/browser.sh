#!/bin/bash
# Plays the patient's browser for scripts/dry_test.sh. Prints PASS/FAIL lines.
# Env: LINK (personal link), or PUSER PPASS (password access); ACC ACC_KEY DRY_USER DRY_PASS MODE (full = also try attacks)
J=/tmp/jar; SEEN=/tmp/seen; : > "$SEEN"; rm -f "$J"
P=https://results.dry.test      # the public name
STAFF=https://rayd-proxy         # a short name: the staff side

pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; }
req() {   # one request, no redirect following; sets CODE and LOC; keeps all the browser saw
    curl -sk -A "Mozilla/5.0 (dry test)" -b "$J" -c "$J" -D /tmp/h -o /tmp/b "$@"
    cat /tmp/h /tmp/b >> "$SEEN"
    CODE=$(awk 'NR==1{print $2}' /tmp/h)
    LOC=$(grep -i '^location:' /tmp/h | head -1 | cut -d' ' -f2- | tr -d '\r')
}
abs() { [[ "$1" == /* ]] && echo "$P$1" || echo "$1"; }

# ── Patient flow ──────────────────────────────────────────────────────────────
if [ -n "${LINK:-}" ]; then
    req "$P/"
    [ "$CODE" = 200 ] && ! grep -qi 'type="password"' /tmp/b && pass "the username and password page is off" || fail "the username and password page is off (HTTP $CODE)"
    req -A "WhatsApp/2.23" "$LINK"
    [ "$CODE" = 200 ] && [ -z "$LOC" ] && pass "a chat app's link preview opens nothing" || fail "link preview (HTTP $CODE, went to: ${LOC:-nowhere})"
    req "$P/r/not-a-real-link"
    [ "$CODE" = 404 ] && pass "an unknown link opens nothing" || fail "an unknown link opens nothing (HTTP $CODE)"
    ENTRY=$LINK
else
TOKEN=$(curl -sk -b "$J" -c "$J" "$P/" | grep -o 'name="csrf_token" value="[^"]*"' | sed 's/.*value="//;s/"$//')
req -d "csrf_token=$TOKEN&username=$PUSER&password=wrong" "$P/"
[ "$CODE" = 200 ] && grep -q "Invalid username or password" /tmp/b && pass "a wrong password is refused" || fail "a wrong password is refused (HTTP $CODE)"
ENTRY="$P/"
set -- -d "csrf_token=$TOKEN&username=$PUSER&password=$PPASS"
fi
req "$@" "$ENTRY"
if [ "$CODE" = 302 ] && grep -qi '^set-cookie: rayd_viewer=' /tmp/h; then pass "$([ -n "${LINK:-}" ] && echo "the personal link, without a login," || echo "patient $PUSER logs in and") opens a viewer session"
else fail "a viewer session opens (HTTP $CODE: RAYD could not log in to the PACS?)"; exit 0; fi
if grep -qi '^set-cookie: DRYPACS=' /tmp/h && [ "$LOC" = /images ]; then pass "RAYD logs in to the PACS server-side and hands over only the opened session"
else fail "RAYD hands over the PACS session (Location: ${LOC:-none})"; exit 0; fi

req "$P/images"
SRC=$(grep -o '<iframe src="[^"]*"' /tmp/b | sed 's/^<iframe src="//;s/"$//;s/&amp;/\&/g')
if [ "$CODE" = 200 ] && [[ "$SRC" == /*"$ACC_KEY=$ACC"* ]]; then pass "the viewer opens in a frame: no accession in the address bar"
else fail "the viewer opens in a frame (HTTP $CODE)"; exit 0; fi

VIEWER_URL=$(abs "$SRC")
req "$VIEWER_URL"
if [ "$CODE" = 200 ] && grep -q "DRY-VIEWER-OK accession=$ACC" /tmp/b; then pass "viewer opens study $ACC"
else fail "viewer opens study $ACC (HTTP $CODE)"; fi

VBASE="${VIEWER_URL%%\?*}"; VBASE="${VBASE%/*}"
req -H "Origin: $P" -H "Referer: $VIEWER_URL" "$VBASE/dry-viewer.js"
[ "$CODE" = 200 ] && pass "viewer files load through RAYD" || fail "viewer files load through RAYD (HTTP $CODE)"
req "$P/dry-elsewhere/file.js"
[ "$CODE" = 200 ] && pass "so do viewer files outside the viewer's own folder" || fail "viewer files outside the viewer's folder (HTTP $CODE)"

# ── Attacks ───────────────────────────────────────────────────────────────────
if [ "$MODE" = full ]; then
    req "$VBASE/dry-viewer.html?$ACC_KEY=OTHER999"
    [ "$CODE" = 403 ] && pass "asking for another accession is refused" || fail "asking for another accession is refused (HTTP $CODE)"

    req -H "Origin: https://other.example" "$VBASE/dry-viewer.js"
    [ "$CODE" = 403 ] && pass "a request from another site's page is refused by the PACS" || fail "a request from another site's page is refused (HTTP $CODE)"

    C=$(curl -sk -o /dev/null -w '%{http_code} %{redirect_url}' "$VBASE/dry-viewer.js")
    [ "$C" = "302 $P/" ] && pass "the viewer refuses a browser without a session" || fail "viewer without a session ($C)"

    C=""
    for path in /login /admin/portal /admin/portal/config /static/js/tailwind.js; do
        C="$C$(curl -sk -o /dev/null -w '%{redirect_url} ' "$P$path")"
    done
    [ "$C" = "$P/ $P/ $P/ $P/ " ] && pass "the public name has no staff pages" || fail "staff pages on the public name (went to: $C)"
    req "$P/r/../login"; [ "$LOC" = / ] || [ "$CODE" = 404 ] || fail "/r/../login (HTTP $CODE)"
    req --path-as-is "$P/r/..%2f..%2flogin"; grep -qi 'name="password"' /tmp/b && fail "staff login reached through /r/"

    C=$(curl -sk -o /dev/null -w '%{http_code}' "$STAFF/login")
    [ "$C" = 200 ] && pass "staff log in on the internal address" || fail "staff login on the internal address (HTTP $C)"
    C=""
    for path in /patient /images /_rayd/auth /_rayd/page "${LINK#"$P"}"; do
        C="$C$(curl -sk -o /dev/null -w '%{http_code} ' -H "X-Rayd-Auth-Request: 1" "$STAFF$path")"
    done
    [ "$C" = "404 404 404 404 404 " ] && pass "the internal address has no patient pages" || fail "patient pages on the internal address ($C)"

    C=""
    for path in auth page ended; do
        req -H "X-Rayd-Auth-Request: 1" "$P/_rayd/$path"; C="$C$CODE "
    done
    [ "$C" = "404 404 404 " ] && pass "RAYD's internal viewer checks are closed from outside" || fail "internal viewer checks from outside ($C)"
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
    [ "$LOC" = / ] && pass "signing out closes the viewer session" || fail "signing out closes the viewer session (HTTP $CODE)"
fi
