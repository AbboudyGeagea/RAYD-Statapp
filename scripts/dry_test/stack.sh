# Throwaway RAYD portal stack, shared by scripts/dry_test.sh and scripts/poc.sh.
# Sourced. The caller sets PFX (container prefix), NET, REPO, APP_IMAGE, TMP and
# defines error().

dq() { docker exec ${PFX}_db psql -U etl_user -d etl_db -tAc "$1" 2>/dev/null | tr -d '\r'; }

# log_has CONTAINER TEXT. Not "docker logs | grep -q": grep stops at the first
# match, docker logs then dies on the closed pipe, and pipefail reports "not found".
log_has() { [[ "$(docker logs "$1" 2>&1 | tr -d '\0')" == *"$2"* ]]; }

stack_down() {
    docker rm -fv ${PFX}_proxy ${PFX}_pacs ${PFX}_app ${PFX}_db >/dev/null 2>&1
    docker network rm $NET >/dev/null 2>&1
    return 0
}

stack_find_image() {   # RAYD_DRY_IMAGE=<image> tests another build instead of the installed one
    APP_IMAGE="${RAYD_DRY_IMAGE:-$(docker inspect rayd_service --format '{{.Config.Image}}' 2>/dev/null)}"
    [ -n "$APP_IMAGE" ] || error "No installed RAYD found (rayd_service). Install first: sudo bash install.sh"
    local img
    for img in postgres:15 nginx:stable-alpine; do
        docker image inspect "$img" >/dev/null 2>&1 || error "Docker image $img is missing (it comes with the install)."
    done
}

_schema_loaded() {   # init finished and the schema answers (settings starts empty: test the table, not a row)
    log_has ${PFX}_db "init process complete" \
        && [ "$(dq "SELECT to_regclass('public.settings') IS NOT NULL")" = t ]
}

stack_db() {
    docker run -d --name ${PFX}_db --network $NET \
        -e POSTGRES_USER=etl_user -e POSTGRES_PASSWORD=drytest -e POSTGRES_DB=etl_db \
        -v "$REPO/init-db/schema.sql:/docker-entrypoint-initdb.d/01_schema.sql:ro" postgres:15 >/dev/null \
        || error "Could not start the test database."
    local w=0
    until _schema_loaded || [ $w -ge 900 ]; do sleep 5; w=$((w+5)); done
    _schema_loaded || error "Test database did not load the schema in time."
    dq "INSERT INTO settings (key, value) VALUES ('license', '{\"tier\":\"portal\",\"reports\":[],\"patient_portal\":true,\"adapter_mapper\":false,\"hl7_orders\":false,\"oru_analytics\":false,\"custom_reports\":false,\"cd_print\":false,\"er_dashboard\":false,\"capacity_ladder\":false,\"saved_reports\":false,\"super_report\":false,\"referring_intel\":false,\"financial\":false,\"scheduling\":false,\"live_feed\":false,\"ai_report\":false}') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;" >/dev/null
}

stack_app() {
    docker run -d --name ${PFX}_app --network $NET --network-alias rayd-app \
        -e SECRET_KEY="$(openssl rand -hex 32)" \
        -e POSTGRES_USER=etl_user -e POSTGRES_PASSWORD=drytest -e POSTGRES_HOST=${PFX}_db -e POSTGRES_PORT=5432 -e POSTGRES_DB=etl_db \
        -e PATIENT_PORTAL_ENABLED=true -e LIVE_FEED_ENABLED=false -e HL7_ALLOWED_SENDERS= -e TZ="${TZ:-Asia/Beirut}" \
        "$APP_IMAGE" >/dev/null || error "Could not start the test app."
    local w=0
    until docker exec ${PFX}_app curl -sf http://localhost:8080/health -o /dev/null 2>/dev/null || [ $w -ge 180 ]; do sleep 3; w=$((w+3)); done
    if ! docker exec ${PFX}_app curl -sf http://localhost:8080/health -o /dev/null 2>/dev/null; then
        docker logs ${PFX}_app 2>&1 | tail -30
        error "The test app did not start (log above)."
    fi
    if ! log_has ${PFX}_app "License tier: portal"; then
        docker logs ${PFX}_app 2>&1 | grep -i "licen[sc]e" | tail -5
        error "The test app did not start in portal mode (its licence lines are above)."
    fi
}

stack_settings() {   # needs exported TPL VIEWER_USER VIEWER_PASS; optional PORTAL_URL VIEWER_URL_PUBLIC
    docker exec -i -e TPL -e VIEWER_USER -e VIEWER_PASS -e PORTAL_URL -e VIEWER_URL_PUBLIC ${PFX}_app python3 - <<'PY' || error "Could not write the test settings."
import os, psycopg2
from utils.crypto import encrypt
e = os.environ
c = psycopg2.connect(host=e["POSTGRES_HOST"], dbname=e["POSTGRES_DB"], user=e["POSTGRES_USER"], password=e["POSTGRES_PASSWORD"])
with c, c.cursor() as cur:
    for k, v in (("pacs_url_template", e["TPL"]), ("pacs_username", e.get("VIEWER_USER", "")),
                 ("pacs_password", encrypt(e.get("VIEWER_PASS", ""))),
                 ("portal_base_url", e.get("PORTAL_URL", "")), ("pacs_proxy_public_url", e.get("VIEWER_URL_PUBLIC", ""))):
        cur.execute("UPDATE portal_config SET config_value = %s WHERE config_key = %s", (v, k))
PY
}

stack_fake_pacs() {   # needs exported TPL VIEWER_USER VIEWER_PASS
    docker run -d --name ${PFX}_pacs --network $NET --network-alias dry-pacs \
        -e PACS_TEMPLATE="$TPL" -e DRY_USER="$VIEWER_USER" -e DRY_PASS="$VIEWER_PASS" \
        -v "$REPO/scripts/dry_test/fake_pacs.py:/fake_pacs.py:ro" "$APP_IMAGE" python3 -u /fake_pacs.py >/dev/null \
        || error "Could not start the fake PACS."
}

stack_proxy() {   # stack_proxy CERT_NAME [extra docker run options, e.g. -p 9443:443]
    local name=$1 san; shift
    [[ "$name" =~ ^[0-9.]+$ ]] && san="IP:$name" || san="DNS:$name"
    mkdir -p "$TMP/conf.d" "$TMP/certs"
    cp "$REPO/nginx/conf.d/default.conf" "$TMP/conf.d/"
    # A portal published on another port: the "session over" redirect must name it.
    [ -n "${PORTAL_PORT:-}" ] && sed -i "s#https://\$host/portal#https://\$host:${PORTAL_PORT}/portal#" "$TMP/conf.d/default.conf"
    # What "poc.sh report" reads. Only in the test stack's own container log.
    cat > "$TMP/conf.d/00_test_log.conf" <<'LOG'
log_format teststack escape=json '{"port":"$server_port","status":"$status","method":"$request_method","uri":"$request_uri",'
    '"to":"$sent_http_location","set":"$upstream_http_set_cookie","cookies":"$http_cookie","poc":"$http_x_rayd_poc"}';
LOG
    sed -i 's#access.log combined buffer=32k flush=5s;#access.log teststack;#' "$TMP/conf.d/default.conf"
    printf '# test stack\n' > "$TMP/conf.d/staff_networks.local"
    openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=$name" -addext "subjectAltName=$san" \
        -keyout "$TMP/certs/privkey.pem" -out "$TMP/certs/fullchain.pem" 2>/dev/null
    chmod 755 "$TMP" "$TMP/conf.d" "$TMP/certs"; chmod 644 "$TMP/certs/"*.pem
    docker run -d --name ${PFX}_proxy --network $NET --network-alias rayd-proxy "$@" \
        -v "$TMP/conf.d:/etc/nginx/conf.d:ro" -v "$TMP/certs:/etc/nginx/certs:ro" nginx:stable-alpine >/dev/null \
        || error "Could not start the test nginx (port in use?)."
    sleep 3
    docker ps --format '{{.Names}}' | grep -qx ${PFX}_proxy || { docker logs ${PFX}_proxy 2>&1 | tail -5; error "nginx rejected this folder's config (above)."; }
}
