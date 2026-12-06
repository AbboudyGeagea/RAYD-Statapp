#!/usr/bin/env bash
# scripts/fix_oracle_params.sh: TEMPORARY one-off fix for installs made before commit 223d2381.
#
# install.sh used to save the site's PACS connection as 'oracle_ris', while migration
# 0004 seeds 'oracle_PACS' with a placeholder host (192.168.2.70) and no password. The
# ETL could pick the placeholder ("DPY-6005 ... No route to host").
#
# This script copies the oracle_ris settings (host, port, SID, user, encrypted password)
# into oracle_PACS and deletes oracle_ris. Optional argument: a host/IP to use instead.
#
#   cd /opt/rayd && sudo bash scripts/fix_oracle_params.sh                 # copy from oracle_ris
#   cd /opt/rayd && sudo bash scripts/fix_oracle_params.sh 192.168.1.54    # also force the host
#
# Safe to run twice: with no oracle_ris row left it only applies the optional host.
set -euo pipefail

NEW_HOST="${1:-}"
if [ -n "$NEW_HOST" ] && ! [[ "$NEW_HOST" =~ ^[A-Za-z0-9._-]+$ ]]; then
    echo "Invalid host: $NEW_HOST" >&2; exit 1
fi

psql_db() { docker exec -i rayd_db psql -U etl_user -d etl_db -v ON_ERROR_STOP=1 "$@"; }
show() {
    psql_db -c "SELECT name, host, port, sid, username,
                       COALESCE(password, '') <> '' AS has_password, mode
                  FROM db_params ORDER BY name;"
}

echo "== Before"
show

psql_db -1 -v new_host="$NEW_HOST" <<'SQL'
-- Make sure oracle_PACS exists (migration 0004 normally creates it).
INSERT INTO db_params (name, db_role, db_type, port, sid, username, password, mode)
VALUES ('oracle_PACS', 'source', 'oracle', 1521, 'mst1', 'sys', '', 'SYSDBA')
ON CONFLICT (name) DO NOTHING;

-- Copy the settings install.sh saved under oracle_ris.
UPDATE db_params p
   SET host = r.host, port = r.port, sid = r.sid, username = r.username,
       password = r.password, mode = 'SYSDBA', updated_at = now()
  FROM db_params r
 WHERE p.name = 'oracle_PACS' AND r.name = 'oracle_ris';

DELETE FROM db_params WHERE name = 'oracle_ris';

-- Optional host override (empty = keep).
UPDATE db_params SET host = :'new_host', updated_at = now()
 WHERE name = 'oracle_PACS' AND :'new_host' <> '';
SQL

echo "== After"
show

HOST=$(psql_db -tA -c "SELECT host FROM db_params WHERE name = 'oracle_PACS';")
HAS_PW=$(psql_db -tA -c "SELECT COALESCE(password, '') <> '' FROM db_params WHERE name = 'oracle_PACS';")

if [ "$HAS_PW" != "t" ]; then
    echo "WARNING: oracle_PACS has no password. Set it on the Oracle Config page before running the ETL."
fi

echo "== Port check from the app container (${HOST}:1521)"
if docker exec rayd_service python -c "import socket; socket.create_connection(('${HOST}', 1521), 5)" 2>/dev/null; then
    echo "OK: ${HOST}:1521 is reachable. Start the ETL with:"
    echo "    sudo docker compose exec rayd-app python app.py -m"
else
    echo "FAILED: ${HOST}:1521 is not reachable from the container."
    echo "        Check the PACS firewall (TCP 1521) and the Oracle listener on ${HOST}."
fi
