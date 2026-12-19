"""
tests/test_access_sweep.py — every GET address of the app, asked by someone who should get nothing
(LAUMC docs/SECURITY_PORTING.md section 4, ported 2026-12-19).

    signed out    every address but PUBLIC sends to /login (or 401/403/404)
    no access     an account with every page tick off and no report assigned gets 403 or a
                  redirect, except the addresses of OPEN_TO_ANY_ACCOUNT, each with its reason

An address added without a gate fails here: gate it, or put it in the list with the reason.
"""
import re

import pytest

from conftest import sign_in

PUBLIC = {
    '/login': 'the sign-in page',
    '/logout': 'signing out',
    '/register': 'the request-an-account page (an admin approves it)',
    '/health': "the containers' health probe: {'status': 'ok'}",
    '/readiness': 'the readiness probe: ok / error per check, no exception text',
}

OPEN_TO_ANY_ACCOUNT = {
    '/viewer/': 'the home page: draws only the cards of the pages ticked',
    '/viewer/dashboard': 'the home page',
    '/viewer/welcome': 'the first page after sign-in',
    '/viewer/briefing': "the home page's daily briefing (department totals)",
    '/viewer/yesterday': "the home page's yesterday card (department totals)",
    '/ai/alerts': 'department alerts in the header bell (department totals; open on LAUMC too)',
    '/api/filter-options': "the reports' dropdown values (modalities, statuses, physicians)",
    '/docs': 'the user guide',
    '/saved/list': "the account's own saved reports",
    '/user/favorites': "the account's own favourites",
    '/profile/password': "the account's own password",
    '/er': 'the ER panel: no page tick of its own on CHN (decision pending)',
    '/er/data': 'the ER panel data: no page tick of its own on CHN (decision pending)',
}

# viewer and viewer2 open Mapping and Report AI whatever their ticks (routes/mapping_controller.py,
# routes/report_ai.py: CHN's role rule). The ticks decide for tec and secretary.
OPEN_TO_VIEWER_ROLES = {
    '/mapping': 'Mapping (view): open to the viewer roles',
    '/mapping/procedures-tab': 'Mapping (view): open to the viewer roles',
    '/mapping/export/modality': 'Mapping (view): open to the viewer roles',
    '/mapping/export/procedure': 'Mapping (view): open to the viewer roles',
    '/report/ai': 'Report AI: open to the viewer role',
}


def _gets(app):
    out = []
    for rule in app.url_map.iter_rules():
        if 'GET' not in rule.methods or rule.endpoint == 'static':
            continue
        url = rule.rule
        for conv, name in re.findall(r'<(?:(\w+):)?(\w+)>', url):
            url = re.sub(r'<(?:\w+:)?' + name + '>', '1' if conv in ('int', 'float') else 'x', url)
        out.append((rule.rule, url))
    return sorted(set(out))


def test_signed_out_gets_nothing(app):
    client, leaks = app.test_client(), []
    for rule, url in _gets(app):
        if rule in PUBLIC:
            continue
        r = client.get(url)
        if r.status_code == 302 and '/login' in r.headers.get('Location', ''):
            continue
        if r.status_code in (401, 403, 404, 405):
            continue
        leaks.append(f'{r.status_code} {rule}')
    assert not leaks, leaks


@pytest.mark.parametrize('role', ['viewer', 'tec'])
def test_an_account_without_access_gets_no_data(app, people, role):
    from db import ALL_FEATURE_KEYS
    client = sign_in(app, people(f'sweep_{role}', role, {k: False for k in ALL_FEATURE_KEYS}))
    allowed = {**PUBLIC, **OPEN_TO_ANY_ACCOUNT, **(OPEN_TO_VIEWER_ROLES if role == 'viewer' else {})}
    leaks = []
    for rule, url in _gets(app):
        if rule in allowed:
            continue
        r = client.get(url)
        if r.status_code in (302, 401, 403, 404, 405):
            continue
        leaks.append(f'{r.status_code} {rule}')
    assert not leaks, '\n'.join(leaks)


def test_a_report_opens_by_url_only_when_assigned(app, people):
    """/report/<id> reads what /viewer/<id> reads: the same rule (routes/report_registry.py)."""
    from conftest import sql
    uid = people('assigned', 'viewer')
    with app.app_context():
        sql("INSERT INTO report_template (report_id, report_name) VALUES (22, 'Report 22') ON CONFLICT DO NOTHING")
        sql("INSERT INTO report_access_control (user_id, report_template_id, is_enabled) VALUES (:u, 22, TRUE)", u=uid)
    client = sign_in(app, uid)
    assert client.get('/report/22/status-drilldown').status_code != 403
    assert client.get('/report/36').status_code == 403
