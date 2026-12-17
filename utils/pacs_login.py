"""
utils/pacs_login.py
-------------------
Logs in to a PACS viewer from its login URL (account in the query), on the
server, and returns only what the patient's browser may have: the PACS session
cookies and the viewer address without the account. The viewer page itself is
fetched the same way: some viewers want the account in that page's link every
time, and repeat it in the page.

The browser cannot do this itself: it would see the login URL, password
included, in the redirects, the address bar and the page.
"""

import html
import ipaddress
import re
import time
from collections import namedtuple
from urllib.parse import parse_qsl, quote, quote_plus, unquote, urlencode, urljoin, urlsplit

import requests
import urllib3

# PACS servers usually run an internal certificate (nginx relays the same way).
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

_REDIRECTS   = (301, 302, 303, 307, 308)
_MAX_HOPS    = 10
_MAX_SECONDS = 30
_MAX_PAGE    = 5 * 1024 * 1024
_LOGIN_FORM  = re.compile(rb"""<input\b[^>]*type\s*=\s*["']?password""", re.I)

# origin: where the viewer now is; location: path and query for the browser;
# cookies: Set-Cookie values; login_paths: the PACS's own login pages on the way.
PacsSession = namedtuple('PacsSession', 'origin location cookies login_paths')
# body: bytes without the account; headers: (name, value) pairs to pass on.
PacsPage    = namedtuple('PacsPage', 'body headers cookies')


class PacsLoginError(Exception):
    """Safe to log: never carries a URL query or the account."""


def account_params(template):
    """Names (lower case) of the template's parameters that carry the account."""
    return {k.lower() for k in re.findall(r'([^?&=/{}]+)=\{(?:username|password)\}', template)}


def same_page_key(path):
    """Windows PACS servers ignore case and a final slash."""
    return unquote(path or '/').lower().rstrip('/')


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


def _new_session(headers):
    http = requests.Session()
    http.trust_env = False      # no proxy or .netrc from the environment
    http.verify    = False
    http.headers.update(headers)
    return http


def _follow(http, url, login_path):
    """Open url like a browser. Returns (final url, response, body, paths passed); raises PacsLoginError."""
    server   = urlsplit(url).hostname
    passed   = []
    deadline = time.monotonic() + _MAX_SECONDS
    for _ in range(_MAX_HOPS):
        left = deadline - time.monotonic()
        if left <= 0:
            raise PacsLoginError(f'{server} took more than {_MAX_SECONDS} s')
        try:
            r = http.get(url, allow_redirects=False, timeout=(min(5, left), min(20, left)), stream=True)
            location = r.headers.get('Location')
            redirected = r.status_code in _REDIRECTS and location
            body = b'' if redirected else r.raw.read(_MAX_PAGE + 1, decode_content=True)
            r.close()
        except (requests.RequestException, urllib3.exceptions.HTTPError) as e:
            # The exception text quotes the URL, account included: type only.
            raise PacsLoginError(f'no answer from {server} ({type(e).__name__})') from None

        path = urlsplit(url).path or '/'
        if not redirected:
            break
        passed.append(path)
        url = urljoin(url, location)
        u = urlsplit(url)
        if u.hostname != server or u.scheme not in ('http', 'https'):
            raise PacsLoginError(f'the PACS redirects to another server ({u.hostname}): '
                                 'use that name in the PACS Login URL')
    else:
        raise PacsLoginError(f'{server} keeps redirecting ({_MAX_HOPS} times)')

    if r.status_code != 200:
        raise PacsLoginError(f'the PACS answered HTTP {r.status_code} at {path}')
    if len(body) > _MAX_PAGE:
        raise PacsLoginError(f'the page at {path} is too large')
    if 'browsernotsupported' in path.lower():
        raise PacsLoginError('the PACS does not support this browser')
    if path.lower().rstrip('/') != login_path.lower().rstrip('/') and _LOGIN_FORM.search(body):
        raise PacsLoginError(f'{server} stopped at its login page ({path}): '
                             'check the PACS address, username and password')
    return url, r, body, passed


def open_pacs_session(login_url, template, headers):
    """
    Log in and return a PacsSession.
    headers: the patient's own User-Agent and language (viewers check the browser).
    Raises PacsLoginError.
    """
    with _new_session(headers) as http:
        url, _, _, passed = _follow(http, login_url, urlsplit(login_url).path)
        end = urlsplit(url)
        viewer = {same_page_key(urlsplit(login_url).path), same_page_key(end.path)}
        return PacsSession(f'{end.scheme}://{end.netloc}',
                           _without_account(url, account_params(template)),
                           [_browser_cookie(c) for c in http.cookies],
                           [p for p in dict.fromkeys(passed) if same_page_key(p) not in viewer])


def _clean_page(page, account, password):
    """
    Remove the account from a page's text. account: {parameter name: value}.
    Raises PacsLoginError rather than return a page that still holds it.
    """
    amp = r'(?:&amp;|&|%26|%2526|\\u0026)'
    for name, value in account.items():
        once  = quote(value, safe='')
        forms = {value, once, quote_plus(value), html.escape(value), quote(once, safe='')}
        value_re = '|'.join(re.escape(f) for f in sorted(forms, key=len, reverse=True))
        # not part of a longer name; %3f, %26 and \u0026 end in letters or digits
        start = rf'(?:(?<![\w.-])|(?<=%3f)|(?<=%26)|(?<=%253f)|(?<=%2526)|(?<=u0026)){re.escape(name)}'
        # name=value in a link, or in a link inside another one, with the & that follows
        page = re.sub(rf"""{start}(?:=|%3D|%253D|\\u003d)(?:{value_re})(?:{amp}|(?=["'<>\s;)#\\]|$))""", '', page, flags=re.I)
        # "name": "value" in a script
        page = re.sub(rf"""({start}["']?\s*[:=]\s*["'])(?:{value_re})(?=["'])""", r'\1', page, flags=re.I)

    look = page
    for _ in range(4):
        if ((len(password) >= 8 and password in look)
                or any(v and re.search(rf'(?<![\w.-]){re.escape(n)}\W{{1,8}}{re.escape(v)}(?!\w)', look, re.I)
                       for n, v in account.items())):
            raise PacsLoginError('the viewer page repeats the account in a form RAYD cannot remove')
        look = html.unescape(unquote(look)).replace('\\u0026', '&').replace('\\u003d', '=')
    return page


def fetch_viewer_page(origin, location, login_url, template, headers, cookies):
    """
    The viewer page at origin + location, asked for with the account in its link
    and returned without it, as a PacsPage.
    cookies: the browser's PACS cookies {name: value}. Raises PacsLoginError.
    """
    sent    = dict(parse_qsl(urlsplit(login_url).query, keep_blank_values=True))
    names   = {k: v for k, v in parse_qsl(urlsplit(template).query, keep_blank_values=True)}
    account = {k: sent.get(k, '') for k in names if k.lower() in account_params(template)}
    password = next((sent.get(k, '') for k, v in names.items() if '{password}' in v), '')

    u     = urlsplit(origin + location)
    query = '&'.join(filter(None, [urlencode(account, quote_via=quote), u.query]))
    host  = u.hostname
    try:
        ipaddress.ip_address(host)
    except ValueError:
        host = host if '.' in host else host + '.local'      # how http.cookiejar names such a host

    with _new_session(headers) as http:
        for name, value in cookies.items():
            http.cookies.set(name, value, domain=host, path='/')
        url, r, body, _ = _follow(http, f'{origin}{u.path}?{query}', urlsplit(login_url).path)
        if not r.headers.get('Content-Type', 'text/html').lower().startswith(('text/html', 'application/xhtml')):
            raise PacsLoginError(f'{urlsplit(url).path} is not a page')
        encoding = r.encoding if 'charset' in r.headers.get('Content-Type', '').lower() else 'utf-8'
        try:
            page = body.decode(encoding, 'surrogateescape')
        except LookupError:
            encoding, page = 'utf-8', body.decode('utf-8', 'surrogateescape')
        keep = ('content-type', 'content-security-policy', 'content-language', 'x-ua-compatible')
        return PacsPage(_clean_page(page, account, password).encode(encoding, 'surrogateescape'),
                        [(k, v) for k, v in r.raw.headers.items() if k.lower() in keep],
                        [_browser_cookie(c) for c in http.cookies if cookies.get(c.name) != c.value])
