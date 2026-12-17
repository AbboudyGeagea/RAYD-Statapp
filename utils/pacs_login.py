"""
utils/pacs_login.py
-------------------
Logs in to a PACS viewer from its login URL (account in the query), on the
server, and returns only what the patient's browser may have: the PACS session
cookies and the viewer address without the account.

The browser cannot do this itself: a PACS may repeat the login URL in its
redirects and write it into the page, password included.
"""

import re
import time
from collections import namedtuple
from urllib.parse import parse_qsl, unquote, urlencode, urljoin, urlsplit

import requests
import urllib3

# PACS servers usually run an internal certificate (nginx relays the same way).
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

_REDIRECTS   = (301, 302, 303, 307, 308)
_MAX_HOPS    = 10
_MAX_SECONDS = 30
_LOGIN_FORM  = re.compile(rb"""<input\b[^>]*type\s*=\s*["']?password""", re.I)

# origin: where the viewer now is; location: path and query for the browser;
# cookies: Set-Cookie values.
PacsSession = namedtuple('PacsSession', 'origin location cookies')


class PacsLoginError(Exception):
    """Safe to log: never carries a URL query or the account."""


def account_params(template):
    """Names (lower case) of the template's parameters that carry the account."""
    return {k.lower() for k in re.findall(r'([^?&=/{}]+)=\{(?:username|password)\}', template)}


def _names_account(value, params):
    """True if value holds an account parameter, also URL-encoded inside another link."""
    for _ in range(4):
        low = value.lower()
        if any(re.search(rf'(?:^|[^\w.-]){re.escape(p)}=', low) for p in params):
            return True
        value = unquote(value)
    return False


def _without_account(url, params):
    u = urlsplit(url)
    query = urlencode([(k, v) for k, v in parse_qsl(u.query, keep_blank_values=True)
                       if k.lower() not in params and not _names_account(v, params)])
    location = (u.path or '/') + (f'?{query}' if query else '')
    if u.fragment and not _names_account(u.fragment, params):
        location += f'#{u.fragment}'
    if not location.startswith('/') or location.startswith('//') or _names_account(location, params):
        raise PacsLoginError('the viewer address could not be separated from the account')
    return location


def _browser_cookie(c):
    http_only = any(k.lower() == 'httponly' for k in getattr(c, '_rest', {}))
    return f"{c.name}={c.value or ''}; Path={c.path or '/'}; Secure; SameSite=Lax" + ('; HttpOnly' if http_only else '')


def open_pacs_session(login_url, template, headers):
    """
    Follow the login like a browser and return a PacsSession.
    headers: the patient's own User-Agent and language (viewers check the browser).
    Raises PacsLoginError.
    """
    first    = urlsplit(login_url)
    deadline = time.monotonic() + _MAX_SECONDS
    url      = login_url

    with requests.Session() as http:
        http.trust_env = False      # no proxy or .netrc from the environment
        http.verify    = False
        http.headers.update(headers)

        for _ in range(_MAX_HOPS):
            left = deadline - time.monotonic()
            if left <= 0:
                raise PacsLoginError(f'{first.hostname} took more than {_MAX_SECONDS} s')
            try:
                r = http.get(url, allow_redirects=False, timeout=(min(5, left), min(20, left)), stream=True)
                location = r.headers.get('Location')
                redirected = r.status_code in _REDIRECTS and location
                body = b'' if redirected else r.raw.read(262144, decode_content=True)
                r.close()
            except (requests.RequestException, urllib3.exceptions.HTTPError) as e:
                # The exception text quotes the URL, account included: type only.
                raise PacsLoginError(f'no answer from {first.hostname} ({type(e).__name__})') from None

            path = urlsplit(url).path or '/'
            if not redirected:
                break
            url = urljoin(url, location)
            u = urlsplit(url)
            if u.hostname != first.hostname or u.scheme not in ('http', 'https'):
                raise PacsLoginError(f'the PACS redirects to another server ({u.hostname}): '
                                     'use that name in the PACS Login URL')
        else:
            raise PacsLoginError(f'{first.hostname} keeps redirecting ({_MAX_HOPS} times)')

        if r.status_code != 200:
            raise PacsLoginError(f'the PACS answered HTTP {r.status_code} at {path}')
        if 'browsernotsupported' in path.lower():
            raise PacsLoginError('the PACS does not support this browser')
        if path.lower().rstrip('/') != first.path.lower().rstrip('/') and _LOGIN_FORM.search(body):
            raise PacsLoginError(f'{first.hostname} stopped at its login page ({path}): '
                                 'check the PACS address, username and password')

        end = urlsplit(url)
        return PacsSession(f'{end.scheme}://{end.netloc}',
                           _without_account(url, account_params(template)),
                           [_browser_cookie(c) for c in http.cookies])
