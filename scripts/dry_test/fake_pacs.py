"""
Fake PACS for scripts/dry_test.sh and scripts/poc.sh. Stands in for the real viewer: it opens a
study only from the login URL format in PACS_TEMPLATE (the site's own format,
host replaced), with the dry-test account DRY_USER / DRY_PASS.

  login URL     -> 302 to <path>/dry-login with the same query (account included)
  dry-login ok  -> session cookie, 302 to <path>/dry-viewer.html, same query again
  viewer page   -> needs that cookie AND the account in its own link, every time,
                   or it goes back to the login; repeats its link in a form. Both
                   as a real viewer does.
  viewer files  -> need the cookie
Clients that are not a browser, and requests from another site's pages (Origin,
Referer), are refused, also as real viewers do.
Every request is printed (PACS-REQUEST ...), so the test can see what arrived.
"""
import html
import http.server
import os
import urllib.parse

TPL    = urllib.parse.urlsplit(os.environ["PACS_TEMPLATE"])
PATH   = TPL.path or "/"
PARAMS = urllib.parse.parse_qs(TPL.query, keep_blank_values=True)
USER, PASS = os.environ["DRY_USER"], os.environ["DRY_PASS"]


def key_for(placeholder):
    return next((k for k, v in PARAMS.items() if placeholder in v[0]), None)


K_USER, K_PASS, K_ACC = key_for("{username}"), key_for("{password}"), key_for("{accession}")
VIEWER = PATH.rstrip("/") + "/dry-viewer.html"
LOGIN  = PATH.rstrip("/") + "/dry-login"
SCRIPT = PATH.rstrip("/") + "/dry-viewer.js"


# Synthetic head phantom (ellipses), no patient data. The slider needs the
# script file, so a working slider shows that viewer files load through RAYD.
PAGE = """<!doctype html><html><head><meta charset="utf-8"><title>Demo viewer</title>
<style>body{margin:0;background:#000;color:#9fd;font:14px monospace;text-align:center}
header{display:flex;justify-content:space-between;padding:12px 16px}svg{height:72vh;max-width:96vw}
input{width:min(420px,80vw)}</style></head><body>
<header><span>DEMO VIEWER - synthetic image</span><span>DRY-VIEWER-OK accession=@ACC@</span></header>
<svg id="img" viewBox="0 0 200 240"><ellipse cx="100" cy="120" rx="80" ry="106" fill="#eee"/>
<ellipse cx="100" cy="121" rx="74" ry="99" fill="#555"/><g id="slice">
<ellipse cx="76" cy="112" rx="15" ry="38" fill="#1c1c1c" transform="rotate(12 76 112)"/>
<ellipse cx="124" cy="112" rx="13" ry="34" fill="#1c1c1c" transform="rotate(-12 124 112)"/>
<circle cx="100" cy="76" r="19" fill="#777"/><circle cx="100" cy="172" r="7" fill="#999"/></g></svg>
<p>Brightness <input id="level" type="range" min="40" max="220" value="100" disabled></p>
<form action="./?@QUERY@"></form><script src="dry-viewer.js"></script></body></html>"""
JS = """const l = document.getElementById('level'); l.disabled = false;
l.oninput = () => { document.getElementById('img').style.filter = `brightness(${l.value}%)`; };"""


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, code, body=b"", headers=()):
        self.send_response(code)
        for k, v in headers:
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urllib.parse.urlsplit(self.path)
        q = urllib.parse.parse_qs(u.query, keep_blank_values=True)
        print(f"PACS-REQUEST {self.path}", flush=True)

        if "Mozilla" not in self.headers.get("User-Agent", ""):
            return self.reply(403, b"browser not supported")
        if any(v and urllib.parse.urlsplit(v).netloc != self.headers.get("Host")
               for v in (self.headers.get("Origin"), self.headers.get("Referer"))):
            return self.reply(403, b"request from another site")
        if u.path.lower() == PATH.lower() and K_ACC in q:
            back = urllib.parse.urlencode({"ReturnUrl": self.path})
            return self.reply(302, headers=[("Location", f"{LOGIN}?{back}&{u.query}")])

        if u.path == LOGIN and K_ACC in q:
            good = (K_USER is None or q.get(K_USER) == [USER]) and (K_PASS is None or q.get(K_PASS) == [PASS])
            if not good:
                print("PACS-LOGIN-REJECTED", flush=True)
                return self.reply(403, b"login rejected")
            acc = q[K_ACC][0]
            print(f"PACS-LOGIN-OK accession={acc}", flush=True)
            return self.reply(302, headers=[
                ("Set-Cookie", "DRYPACS=opened; Path=/; HttpOnly"),
                ("Location", f"http://dry-pacs{VIEWER}?{u.query.split('&', 1)[1]}"),
            ])

        cookies = self.headers.get("Cookie", "").split("; ")
        if "DRYPACS=opened" not in cookies:
            return self.reply(401, b"no PACS session")
        if u.path == VIEWER and ((K_USER and q.get(K_USER) != [USER]) or (K_PASS and q.get(K_PASS) != [PASS])):
            print("PACS-PAGE-WITHOUT-ACCOUNT", flush=True)
            return self.reply(302, headers=[("Location", f"{LOGIN}?ReturnUrl=x")])
        if u.path == VIEWER:
            acc = q.get(K_ACC, ["missing"])[0]
            page = PAGE.replace("@ACC@", html.escape(acc)).replace("@QUERY@", html.escape(u.query))
            return self.reply(200, page.encode(), [("Content-Type", "text/html; charset=utf-8"),
                                                   ("Set-Cookie", "DRYVIEW=1; Domain=dry-pacs; Path=/")])
        if u.path == SCRIPT and "DRYVIEW=1" in cookies:    # RAYD must have moved that cookie to its own name
            return self.reply(200, JS.encode(), [("Content-Type", "text/javascript")])
        if u.path == "/dry-elsewhere/file.js":      # a viewer file outside the login URL's folder
            return self.reply(200, b"// ok", [("Content-Type", "text/javascript")])
        return self.reply(404, b"not found")


http.server.ThreadingHTTPServer(("0.0.0.0", 80), Handler).serve_forever()
