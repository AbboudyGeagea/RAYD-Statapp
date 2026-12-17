"""
Walk the whole patient path as a browser would: portal login, ticket, viewer
session, PACS login (done by RAYD), viewer page and its files.
Runs in the POC app container. Env: PORTAL_URL VIEWER_URL_PUBLIC PUSER PPASS
TPL VIEWER_PASS. Prints PASS / FAIL / WARN lines; exit code 1 on a FAIL.
"""
import html
import http.client
import os
import re
import ssl
import sys
from urllib.parse import quote, urljoin, urlencode, urlsplit

E = os.environ
PORTAL, VIEWER = E["PORTAL_URL"], E["VIEWER_URL_PUBLIC"]
PACS = urlsplit(E["TPL"]).netloc
SECRET = E.get("VIEWER_PASS", "")
# What a leak looks like: "password=<secret>", and the bare secret when it is
# long enough not to match ordinary text.
NEEDLES = [k + quote(SECRET, safe="") for k in re.findall(r"([^?&=]+=)\{password\}", E["TPL"])] if SECRET else []
if len(SECRET) >= 6:
    NEEDLES += [SECRET, quote(SECRET, safe="")]
CTX = ssl._create_unverified_context()      # the POC's own self-signed certificate
BACKEND = {urlsplit(PORTAL).netloc: 443, urlsplit(VIEWER).netloc: 8443}
cookies, leaks = {}, set()


def out(kind, msg):
    print(f"{kind}  {msg}", flush=True)
    if kind == "FAIL":
        sys.exit(1)


def get(url, data=None):
    u = urlsplit(url)
    if u.netloc not in BACKEND:
        out("FAIL", f"the browser is sent to {u.scheme}://{u.netloc}{u.path}, outside RAYD")
    c = http.client.HTTPSConnection("rayd-proxy", BACKEND[u.netloc], context=CTX, timeout=90)
    headers = {"Host": u.netloc, "Cookie": "; ".join(f"{k}={v}" for k, v in cookies.items())}
    if data is not None:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    try:
        c.request("GET" if data is None else "POST", (u.path or "/") + (f"?{u.query}" if u.query else ""), data, headers)
        r = c.getresponse()
        body = r.read().decode("utf-8", "replace")
    except OSError as e:
        out("FAIL", f"no answer for {u.path} ({e}): the viewer at {PACS} may be unreachable or very slow")
    for k, v in r.getheaders():
        if k.lower() == "set-cookie":
            name, _, value = v.split(";")[0].partition("=")
            cookies[name.strip()] = value
    seen = body + "\n".join(f"{k}: {v}" for k, v in r.getheaders())
    if any(n in seen for n in NEEDLES):
        leaks.add(u.path)
    c.close()
    return r.status, r.getheader("Location"), body


_, _, page = get(f"{PORTAL}/portal")
token = re.search(r'name="csrf_token" value="([^"]+)"', page)
code, loc, _ = get(f"{PORTAL}/portal", urlencode(
    {"csrf_token": token.group(1) if token else "", "username": E["PUSER"], "password": E["PPASS"]}))
out("PASS" if code == 302 and (loc or "").endswith("/portal/view") else "FAIL", f"patient login (HTTP {code})")

code, loc, _ = get(f"{PORTAL}/portal/view")
out("PASS" if (loc or "").startswith(f"{VIEWER}/_rayd/open?t=") else "FAIL", f"one-time ticket to the viewer (HTTP {code})")
url = loc
code, loc, _ = get(url)
out("PASS" if code == 302 and "rayd_start=1" in (loc or "") else "FAIL", f"viewer session opened (HTTP {code})")

hops = 0
while code in (301, 302, 303, 307, 308) and loc and hops < 12:
    url, hops = urljoin(url, loc), hops + 1
    code, loc, page = get(url)
if code in (502, 504):
    out("FAIL", f"RAYD cannot reach the viewer at {PACS} (HTTP {code}): check the address, http/https and the firewall")
if urlsplit(url).netloc == urlsplit(PORTAL).netloc:
    out("FAIL", "the viewer session was not accepted (sent back to the portal)")
out("PASS" if code == 200 else "FAIL", f"viewer page {urlsplit(url).path} (HTTP {code}, {len(page)} bytes)")
title = re.search(r"<title[^>]*>(.*?)</title>", page, re.S | re.I)
if title:
    print(f"      page title: {html.unescape(title.group(1)).strip()[:80]}")

files = {urljoin(url, html.unescape(m)) for m in
         re.findall(r'<(?:script|link|img)\b[^>]*?\b(?:src|href)="([^"#]+)"', page, re.I) if not m.startswith("data:")}
direct = sorted(f for f in files if urlsplit(f).netloc not in BACKEND)
bad = []
for f in sorted(files - set(direct))[:40]:
    status = get(f)[0]
    if status >= 400:
        bad.append(f"{urlsplit(f).path} (HTTP {status})")
out("WARN" if bad else "PASS", f"viewer files through RAYD: {len(files) - len(direct) - len(bad)} loaded, {len(bad)} failed"
    + ("".join(f"\n      {b}" for b in bad[:5])))
if PACS in page or direct:
    out("WARN", "the viewer page names other servers directly; patients outside the LAN may not load: "
        + (", ".join(sorted({urlsplit(d).netloc for d in direct})) or PACS))
if leaks:
    out("FAIL", f"the PACS itself sent its password back to the browser at: {', '.join(sorted(leaks))}")
out("PASS", "the PACS password did not reach the browser")
