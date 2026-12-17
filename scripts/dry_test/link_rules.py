"""Personal link rules, with WhatsApp replaced by a list. Runs in the test app container; prints PASS/FAIL."""
import os
import sys

sys.path.insert(0, "/app")
from flask import Flask                     # noqa: E402
from db import db                           # noqa: E402
from routes import portal_bp as p           # noqa: E402

e = os.environ
app = Flask("rules")
app.config["SQLALCHEMY_DATABASE_URI"] = (f"postgresql+psycopg2://{e['POSTGRES_USER']}:{e['POSTGRES_PASSWORD']}"
                                         f"@{e['POSTGRES_HOST']}:{e['POSTGRES_PORT']}/{e['POSTGRES_DB']}")
db.init_app(app)
sent, works = [], True


def fake_send(phone, mrn, config, password="", link="", name=None):
    if works:
        sent.append((phone, p.whatsapp_text(config, mrn, password, link, name)))
    return works, None if works else "down"


p._send_whatsapp = fake_send


def check(ok, label):
    print(f"{'PASS' if ok else 'FAIL'}  {label}" + ("" if ok else f" (messages: {len(sent)})"))


def hl7(acc, phone="", control="SC"):
    p.process_orm_for_portal(f"MSH|^~\\&|X\rPID|||DRYLINK1||DRY^LINK||||||||{phone}\rORC|{control}||{acc}\r", acc)


def hashes():
    return db.session.execute(db.text("SELECT COUNT(*) FROM portal_links l JOIN patient_portal_users u ON u.id = l.portal_user_id "
                                      "WHERE u.mrn = 'DRYLINK1'")).scalar()


with app.app_context():
    hl7("LNK0", "+96170000400", "CA")
    check(not sent, "a cancelled order sends nothing")
    hl7("LNK1", "+96170000400")
    check(len(sent) == 1 and "/portal/v/" in sent[0][1] and "password" not in sent[0][1].lower(),
          "a new study sends one message, with a link and no password")
    hl7("LNK1", "+96170000400")
    check(len(sent) == 1, "another message about the same study sends nothing")
    hl7("LNK2")
    check(len(sent) == 2, "the patient's next study sends its own link, to the phone on file")
    works = False
    hl7("LNK3")
    works = True
    check(hashes() == 2, "a link that could not be sent is dropped")
    hl7("LNK3")
    check(len(sent) == 3, "and is sent with the study's next message")
    uid = db.session.execute(db.text("SELECT id FROM patient_portal_users WHERE mrn = 'DRYLINK1'")).scalar()
    token = sent[0][1].rsplit("/", 1)[1]
    stored = db.session.execute(db.text("SELECT string_agg(token_hash, ' ') FROM portal_links")).scalar()
    check(token not in stored, "the database does not hold the link itself")
    p.revoke_study_links(uid)
    check(hashes() == 0, "staff can cancel all links of a patient")
