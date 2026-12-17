"""
What the browser did in the POC, from the POC nginx log (stdin, JSON lines).
Short on purpose: it is read from a photo. Cookie and parameter names only.
"""
import json
import re
import sys
from urllib.parse import parse_qs, urlsplit

STATIC = re.compile(r"\.(js|css|png|gif|jpe?g|svg|ico|woff2?|ttf|map)$", re.I)
rows = []
for line in sys.stdin:
    try:
        r = json.loads(line)
    except ValueError:
        continue
    if isinstance(r, dict) and "uri" in r and not r["poc"]:      # poc: the script's own walk
        rows.append(r)
if not rows:
    sys.exit("No browser has opened the POC yet. Open the link first, then run the report again.")


def rayd(r):
    return bool(re.match(r"/($|r/|images$|_rayd/)", urlsplit(r["uri"]).path))


def names(link):
    u = urlsplit(link)
    q = ",".join(parse_qs(u.query, keep_blank_values=True))
    return u.path + (f" ({q})" if q else "")


shown = [r for r in rows if not (STATIC.search(urlsplit(r["uri"]).path) and r["status"] < "400")]
print(f"{len(rows)} browser requests, {len(rows) - len(shown)} ordinary files not listed. Last {min(len(shown), 30)}:")
for r in shown[-30:]:
    line = f"{r['status']} {r['method']:<4} {'rayd  ' if rayd(r) else 'viewer'} {names(r['uri'])[:90]}"
    if r["to"]:
        line += f" -> {names(r['to'])[:60]}"
    print(line)
    new = re.findall(r"(?:^|, )([^=;,\s]+)=", r["set"])
    if new and not rayd(r):
        print(f"      PACS sets: {', '.join(dict.fromkeys(new))[:90]}")
last = next((r for r in reversed(rows) if not rayd(r) and r["cookies"]), None)
if last:
    print("Cookies the browser holds:", ", ".join(c.split("=")[0].strip() for c in last["cookies"].split(";"))[:160])
