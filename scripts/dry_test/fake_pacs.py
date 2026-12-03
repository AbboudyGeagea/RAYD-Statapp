"""
Fake PACS for scripts/dry_test.sh. Stands in for the real viewer: it opens a
study only from the login URL format in PACS_TEMPLATE (the site's own format,
host replaced), with the dry-test account DRY_USER / DRY_PASS.

  login URL ok  -> 302 to <path>/dry-viewer.html?<accession key>=ACC + session cookie
  viewer pages  -> need that cookie
Every request is printed (PACS-REQUEST ...), so the test can see what arrived.
"""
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
SCRIPT = PATH.rstrip("/") + "/dry-viewer.js"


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

        if u.path.lower() == PATH.lower() and K_ACC in q:
            good = (K_USER is None or q.get(K_USER) == [USER]) and (K_PASS is None or q.get(K_PASS) == [PASS])
            if not good:
                print("PACS-LOGIN-REJECTED", flush=True)
                return self.reply(403, b"login rejected")
            acc = q[K_ACC][0]
            print(f"PACS-LOGIN-OK accession={acc}", flush=True)
            return self.reply(302, headers=[
                ("Set-Cookie", f"DRYPACS={urllib.parse.quote(acc)}; Domain=dry-pacs; Path=/; HttpOnly"),
                ("Location", f"http://dry-pacs{VIEWER}?{urllib.parse.urlencode({K_ACC: acc})}"),
            ])

        cookie = self.headers.get("Cookie", "")
        session = next((c.split("=", 1)[1] for c in cookie.split("; ") if c.startswith("DRYPACS=")), None)
        if not session:
            return self.reply(401, b"no PACS session")
        if u.path == VIEWER:
            acc = urllib.parse.unquote(session)
            return self.reply(200, f'<html><script src="dry-viewer.js"></script>DRY-VIEWER-OK accession={acc}</html>'.encode())
        if u.path == SCRIPT:
            return self.reply(200, b"console.log('dry viewer');")
        return self.reply(404, b"not found")


http.server.ThreadingHTTPServer(("0.0.0.0", 80), Handler).serve_forever()
