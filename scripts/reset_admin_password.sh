#!/usr/bin/env bash
# reset_admin_password.sh — give a staff account a new random password.
#
# Run on the server, from the repository directory:
#   sudo bash scripts/reset_admin_password.sh            # account "admin"
#   sudo bash scripts/reset_admin_password.sh jdoe       # another account
#
# The account is reactivated and must change the password at its next login.
# If it does not exist, it is created as an admin. The new password is printed
# once, here; nothing has to be typed or pasted.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'
info()  { echo -e "${CYAN}[INFO]${NC}  $*"; }
ok()    { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; exit 1; }

USER_NAME="${1:-admin}"

[ "$(id -u)" -eq 0 ] || error "Run as root: sudo bash scripts/reset_admin_password.sh"
[[ "$USER_NAME" =~ ^[A-Za-z0-9._-]{3,50}$ ]] || error "Username: 3-50 letters, digits, dot, dash or underscore."
docker ps --format '{{.Names}}' | grep -qx rayd_service || error "rayd_service is not running. Start it: sudo docker compose up -d"
docker ps --format '{{.Names}}' | grep -qx rayd_db      || error "rayd_db is not running. Start it: sudo docker compose up -d"

# The password-change form only saves from commit 0b5dae0a on (CSRF fix).
if git merge-base --is-ancestor 0b5dae0a HEAD 2>/dev/null; then
    ok "Code includes the password-change fix."
else
    warn "This checkout predates the password-change fix — run first: sudo bash update.sh"
fi

info "Setting a new password for '${USER_NAME}'..."
NEW_PASS=$(docker exec -i -e RAYD_USER="$USER_NAME" rayd_service python3 - <<'PY'
import os, secrets, string, sys
import psycopg2
from werkzeug.security import generate_password_hash

alpha = "".join(c for c in string.ascii_letters + string.digits if c not in "O0oIl1")
pw = "".join(secrets.choice(alpha) for _ in range(16))
user = os.environ["RAYD_USER"]

conn = psycopg2.connect(host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"],
                        dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"],
                        password=os.environ["POSTGRES_PASSWORD"])
with conn, conn.cursor() as cur:
    h = generate_password_hash(pw)
    cur.execute("""UPDATE users SET password_hash = %s, status = 'active', must_change_password = TRUE
                   WHERE username = %s""", (h, user))
    if cur.rowcount == 0:
        cur.execute("""INSERT INTO users (username, password_hash, role, full_name, status, must_change_password)
                       VALUES (%s, %s, 'admin', 'Administrator', 'active', TRUE)""", (user, h))
        sys.stderr.write(f"Account '{user}' did not exist: created as admin.\n")
print(pw)
PY
) || error "Could not set the password. Check: sudo docker compose logs rayd-app --tail 50"

echo ""
info "Staff accounts now:"
docker exec rayd_db psql -U etl_user -d etl_db -c \
    "SELECT username, role, status, must_change_password FROM users ORDER BY id;"

HOST_IP=$(hostname -I 2>/dev/null | awk '{print $1}')
echo "=================================================="
echo -e "${GREEN}  Password reset${NC}"
echo "=================================================="
echo "  User:     ${USER_NAME}"
echo "  Password: ${NEW_PASS}    (shown once — you will set your own at login)"
echo "  Login:    https://${HOST_IP:-<server-ip>}/login   (from a PC on the LAN)"
echo ""
