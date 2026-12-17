"""Make a personal link for a patient and print it with the message WhatsApp would carry.
Runs in the test app container: python3 - MRN   (stdout: JSON)"""
import json
import os
import sys

sys.path.insert(0, "/app")
from flask import Flask                                                                     # noqa: E402
from db import db                                                                           # noqa: E402
from routes.portal_bp import _get_config, create_study_link, whatsapp_text                  # noqa: E402

e, mrn = os.environ, sys.argv[1]
app = Flask("poc")
app.config["SQLALCHEMY_DATABASE_URI"] = (f"postgresql+psycopg2://{e['POSTGRES_USER']}:{e['POSTGRES_PASSWORD']}"
                                         f"@{e['POSTGRES_HOST']}:{e['POSTGRES_PORT']}/{e['POSTGRES_DB']}")
db.init_app(app)
with app.app_context():
    row = db.session.execute(db.text(
        "SELECT id, full_name, accession_number FROM patient_portal_users WHERE mrn = :m"), {"m": mrn}).fetchone()
    if not row:
        sys.exit(f"no portal account for {mrn}")
    config = _get_config()
    _, link = create_study_link(row.id, row.accession_number, config)
    if not link:
        sys.exit("no link could be made (Portal Base URL or accession missing)")
    print(json.dumps({"name": row.full_name or "", "accession": row.accession_number, "link": link,
                      "message": whatsapp_text(config, mrn, link=link, name=row.full_name)}))
