"""
Why does the PACS viewer ask for a login again? Logs in to the viewer saved in
the POC, then asks for the viewer page in several ways, each with a new login,
and shows what the viewer page does with the link. Run by "poc.sh probe", in the
POC app container. Read from a photo: short lines, account values masked.
"""
import html
import os
import re
import sys
import warnings
from urllib.parse import parse_qs, parse_qsl, quote, unquote, urlencode, urljoin, urlsplit

import psycopg2
import requests

sys.path.insert(0, "/app")
from routes.portal_bp import build_pacs_login_url          # noqa: E402
from utils.crypto import decrypt                           # noqa: E402
from utils.pacs_login import account_params                # noqa: E402

warnings.filterwarnings("ignore")
E = os.environ
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0",
      "Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Accept-Language": "en-US,en;q=0.5"}
RELAY = {"X-Real-IP": "192.0.2.10", "X-Forwarded-For": "192.0.2.10", "X-Forwarded-Proto": "https", "Connection": "close"}

db = psycopg2.connect(host=E["POSTGRES_HOST"], dbname=E["POSTGRES_DB"], user=E["POSTGRES_USER"], password=E["POSTGRES_PASSWORD"])
cur = db.cursor()
cur.execute("SELECT config_key, config_value FROM portal_config WHERE config_key LIKE 'pacs_%'")
CFG = dict(cur.fetchall())
CFG["pacs_password"] = SECRET = decrypt(CFG["pacs_password"])
cur.execute("SELECT accession_number, mrn FROM patient_portal_users ORDER BY updated_at DESC NULLS LAST LIMIT 1")
ACC, MRN = cur.fetchone()
LOGIN = build_pacs_login_url(CFG, ACC, MRN)
ACCOUNT = account_params(CFG["pacs_url_template"])
USER_KEY = next((k for k, v in parse_qsl(urlsplit(CFG["pacs_url_template"]).query) if v == "{username}"), None)
MASK = re.compile(r"((?:%s)(?:=|%%3d|%%253d|[\"']?\s*[:,]\s*[\"']))[^&\"'%%<>\s]*" % "|".join(map(re.escape, ACCOUNT)), re.I)


def mask(text):
    if len(SECRET) >= 6:
        text = text.replace(SECRET, "***").replace(quote(SECRET, safe=""), "***")
    return MASK.sub(r"\1***", text)


def brief(url):
    u = urlsplit(url)
    return u.path + (f" ({', '.join(parse_qs(u.query, keep_blank_values=True))})" if u.query else "")


def ask(http, url):
    return http.get(url, allow_redirects=False, timeout=30)


def login(show=False):
    http = requests.Session()
    http.verify, http.trust_env = False, False
    http.headers.update(UA)
    url = LOGIN
    for _ in range(10):
        r = ask(http, url)
        if show:
            print(f"  {r.status_code} {brief(url)}" + (f"  sets {', '.join(c.name for c in r.cookies)}" if r.cookies else ""))
        if not r.is_redirect:
            return http, url, r
        url = urljoin(url, r.headers["Location"])
    sys.exit("The PACS keeps redirecting.")


print("1. LOGIN")
try:
    http, page_url, page = login(show=True)
except requests.RequestException as e:
    sys.exit(f"No answer from the PACS ({type(e).__name__}).")
for c in http.cookies:
    flags = ",".join(k for k in c._rest) or "-"
    print(f"  cookie {c.name}: path {c.path}, {len(c.value or '')} characters, secure {c.secure}, {flags}")

print("2. ASK FOR THE VIEWER PAGE AGAIN, NEW LOGIN EACH TIME")
base, query = page_url.split("?", 1) if "?" in page_url else (page_url, "")
pairs = parse_qsl(query, keep_blank_values=True)
clean = [(k, v) for k, v in pairs if k.lower() not in ACCOUNT]
user = [(k, v) for k, v in pairs if k == USER_KEY]
WAYS = [("A same link, with account", pairs, {}), ("B accession only", clean, {}),
        ("C accession only, as relayed", clean, RELAY), ("D no parameters", [], {}),
        ("E username + accession", user + clean, {})]
for label, params, extra in WAYS:
    try:
        http, _, _ = login()
        http.headers.update(extra)
        r = ask(http, base + (f"?{urlencode(params)}" if params else ""))
        dropped = re.findall(r"([^=;,\s]+)=[^;]*;[^,]*expires=[^;]*(?:1970|199\d|20[01]\d)", r.headers.get("Set-Cookie", ""), re.I)
        print(f"  {label}: {r.status_code}" + (f" -> {brief(r.headers['Location'])}" if r.is_redirect else f", {len(r.text)} characters")
              + (f"  deletes {', '.join(dropped)}" if dropped else ""))
    except requests.RequestException as e:
        print(f"  {label}: no answer ({type(e).__name__})")

print("3. WHERE THE VIEWER PAGE REPEATS THE ACCOUNT")
text, keys = page.text, "|".join(map(re.escape, sorted(ACCOUNT)))
spots = [m.start() for m in re.finditer(rf"(?:{keys})(?:=|%3d|[\"']?\s*[:,])", text, re.I)]
last = -200
for pos in spots[:6]:
    if pos - last > 120:
        print("  ..." + " ".join(mask(html.unescape(text[max(0, pos - 70):pos + 90])).split())[:150])
        last = pos
if not spots:
    print("  nowhere")

print("4. SCRIPTS THAT READ THE LINK")
http, _, _ = login()
wanted, found = re.compile(rf"{keys}|accession_number", re.I), 0
for src in dict.fromkeys(re.findall(r"<script\b[^>]*?\bsrc=[\"']([^\"']+)", text, re.I)):
    url = urljoin(page_url, html.unescape(src))
    if urlsplit(url).netloc != urlsplit(page_url).netloc:
        continue
    try:
        js = ask(http, url).text
    except requests.RequestException:
        continue
    hits = [m for m in wanted.finditer(js) if m.group().lower() != "password"]
    if hits and found < 5:
        found += 1
        m = hits[0]
        print(f"  {urlsplit(url).path.rsplit('/', 1)[-1]}: {len(hits)}x ..."
              + " ".join(mask(js[max(0, m.start() - 60):m.end() + 60]).split())[:130])
if not found:
    print("  none of the page's own scripts")
