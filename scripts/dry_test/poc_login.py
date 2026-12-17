"""Give a POC patient a password and print it with the message WhatsApp would carry.
Runs in the POC app container: python3 - MRN   (stdout: JSON)"""
import json
import os
import sys

import psycopg2
from werkzeug.security import generate_password_hash

sys.path.insert(0, "/app")
from routes.portal_bp import _fill, _generate_password  # noqa: E402

e = os.environ
mrn, password = sys.argv[1], _generate_password()
conn = psycopg2.connect(host=e["POSTGRES_HOST"], dbname=e["POSTGRES_DB"],
                        user=e["POSTGRES_USER"], password=e["POSTGRES_PASSWORD"])
with conn, conn.cursor() as cur:
    cur.execute("""UPDATE patient_portal_users SET password_hash = %s WHERE mrn = %s
                   RETURNING full_name, accession_number""",
                (generate_password_hash(password, method="pbkdf2:sha256"), mrn))
    row = cur.fetchone()
    if not row:
        sys.exit(f"no portal account for {mrn}")
    cur.execute("SELECT config_key, config_value FROM portal_config")
    cfg = dict(cur.fetchall())
print(json.dumps({
    "name": row[0] or "", "accession": row[1] or "", "password": password,
    "message": _fill(cfg.get("whatsapp_message_template"), {
        "name": mrn, "username": mrn, "password": password,
        "hospital_name": cfg.get("hospital_name") or "Our Hospital",
        "portal_url": (cfg.get("portal_base_url") or "").rstrip("/") + "/portal",
    }),
}))
