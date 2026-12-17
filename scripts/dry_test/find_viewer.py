"""Print https or http, whichever a web server answers on at HOST[:PORT]. Exit 1 if neither.
Asks for the front page only; an open port without an HTTP answer does not count."""
import http.client
import ssl
import sys

for scheme in ("https", "http"):
    try:
        c = (http.client.HTTPSConnection(sys.argv[1], timeout=10, context=ssl._create_unverified_context())
             if scheme == "https" else http.client.HTTPConnection(sys.argv[1], timeout=10))
        c.request("GET", "/")
        c.getresponse()
        print(scheme)
        sys.exit(0)
    except (OSError, http.client.HTTPException):
        continue
sys.exit(1)
