"""
Walk the whole patient path as a browser would: personal link, ticket, viewer
session, PACS login (done by RAYD), viewer page and its files.
Runs in the POC app container. Env: PORTAL_URL VIEWER_URL_PUBLIC LINK TPL VIEWER_PASS. Prints PASS / FAIL / WARN lines; exit code 1 on a FAIL.
"""
import html
import http.client
import os
import re
import ssl
import sys
from urllib.parse import parse_qs, quote, unquote, urljoin, urlsplit

E = os.environ
PORTAL, VIEWER = E["PORTAL_URL"], E["VIEWER_URL_PUBLIC"]
PACS = urlsplit(E["TPL"]).netloc
SECRET = E.get("VIEWER_PASS", "")
# What a leak looks like: "password=<secret>", and the bare secret when it is
# long enough not to match ordinary text. Compared after decoding (see leaked).
NEEDLES = [k + SECRET for k in re.findall(r"([^?&=]+=)\{password\}", E["TPL"])] if SECRET else []
if len(SECRET) >= 6:
    NEEDLES.append(SECRET)
# PACS viewers refuse a client that is not a known browser.
BROWSER = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36",
           "Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Accept-Language": "en-US,en;q=0.9",
           "X-Rayd-Poc": "1"}       # keeps this walk out of "poc.sh report"
CTX = ssl._create_unverified_context()      # the POC's own self-signed certificate
BACKEND = {urlsplit(PORTAL).netloc: 443, urlsplit(VIEWER).netloc: 8443}
cookies, leaks = {}, set()


def out(kind, msg):
    print(f"{kind}  {msg}", flush=True)
    if kind == "FAIL":
        sys.exit(1)


def leaked(text):
    """The secret, also inside a link wrapped in another one (ReturnUrl=%2fPortal%3fpassword%3d...)."""
    for _ in range(4):
        if any(n in text for n in NEEDLES):
            return True
        text = html.unescape(unquote(text))
    return False


def show(url):
    """Path and parameter names only: the values can hold the PACS account."""
    u = urlsplit(url)
    names = ", ".join(parse_qs(u.query, keep_blank_values=True))
    return u.path + (f"  ({names})" if names else "")


def get(url, data=None):
    u = urlsplit(url)
    if u.netloc not in BACKEND:
        out("FAIL", f"the browser is sent to {u.scheme}://{u.netloc}{u.path}, outside RAYD")
    c = http.client.HTTPSConnection("rayd-proxy", BACKEND[u.netloc], context=CTX, timeout=90)
    headers = {**BROWSER, "Host": u.netloc, "Cookie": "; ".join(f"{k}={v}" for k, v in cookies.items())}
    if data is not None:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    target = quote((u.path or "/") + (f"?{u.query}" if u.query else ""), safe="%/?&=:;,@+$!*'()~[]")   # as a browser: space -> %20
    try:
        c.request("GET" if data is None else "POST", target, data, headers)
        r = c.getresponse()
        body = r.read().decode("utf-8", "replace")
    except (OSError, http.client.HTTPException) as e:
        out("FAIL", f"no answer for {u.path} ({e}): the viewer at {PACS} may be unreachable or very slow")
    for k, v in r.getheaders():
        if k.lower() == "set-cookie":
            name, _, value = v.split(";")[0].partition("=")
            cookies[name.strip()] = value
    seen = body + "\n".join(f"{k}: {v}" for k, v in r.getheaders())
    if leaked(seen):
        leaks.add(u.path)
    c.close()
    return r.status, r.getheader("Location"), body


_, _, page = get(f"{PORTAL}/portal")
out("FAIL" if re.search(r'type="password"', page) else "PASS", "the username and password page is off")
code, loc, _ = get(E["LINK"])
out("PASS" if (loc or "").startswith(f"{VIEWER}/_rayd/open?t=") else "FAIL", f"the personal link opens without a login (HTTP {code})")
url = loc
code, loc, _ = get(url)
if code == 502:
    out("FAIL", "RAYD could not log in to the PACS (reason below)")
out("PASS" if code == 302 and "rayd_viewer" in cookies else "FAIL", f"RAYD logged in to the PACS, viewer session opened (HTTP {code})")

if urlsplit(loc or "").path == "/_rayd/images":
    frame_url = urljoin(url, loc)
    code, _, page = get(frame_url)
    inner = re.search(r'<iframe src="([^"]+)"', page)
    out("PASS" if code == 200 and inner else "FAIL", f"the viewer opens in a frame, address bar: {urlsplit(frame_url).path} (HTTP {code})")
    url, loc, code = frame_url, html.unescape(inner.group(1)), 302

hops = 0
while code in (301, 302, 303, 307, 308) and loc and hops < 12:
    url, hops = urljoin(url, loc), hops + 1
    code, loc, page = get(url)
    print(f"      step {hops}: {show(url)} -> HTTP {code}", flush=True)
if code in (301, 302, 303, 307, 308):
    out("FAIL", f"the viewer keeps redirecting ({hops} times)")
if code in (502, 504):
    out("FAIL", f"RAYD cannot reach the viewer at {PACS} (HTTP {code}): check the address, http/https and the firewall")
if urlsplit(url).netloc == urlsplit(PORTAL).netloc:
    out("FAIL", "the viewer session was not accepted (sent back to the portal)")
out("PASS" if code == 200 else "FAIL", f"viewer page {urlsplit(url).path} (HTTP {code}, {len(page)} bytes)")
title = re.search(r"<title[^>]*>(.*?)</title>", page, re.S | re.I)
if title:
    print(f"      page title: {html.unescape(title.group(1)).strip()[:80]}")

if "browsernotsupported" in url.lower():
    out("FAIL", "the viewer answers 'browser not supported'")
if re.search(r"""<input\b[^>]*type=["']?password""", page, re.I):
    out("FAIL", "the PACS asks for a login again after RAYD logged in. Next: sudo bash scripts/poc.sh probe")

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
    out("FAIL", f"the PACS sends its password back to the browser at: {', '.join(sorted(leaks))}")
out("PASS", "the PACS password did not reach the browser")
