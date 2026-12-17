"""
tests/test_access_sweep.py — every route, asked by someone who holds nothing (security, 2026-12-17).

A capability check is easy to forget on one route of a blueprint, and reading the code does not
show it. So: every route the app registers is called twice, by nobody signed in and by a User who
holds the RH site but has no page and no report ticked. Whatever answers 200 to them must be in
the short list below, with the reason it is open. A new route that forgets its check fails here.
"""
import pytest
from sqlalchemy import text

UID = 98700

# endpoint -> why someone with nothing ticked may open it
OPEN_TO_ANY_ACCOUNT = {
    # one's own account and preferences
    'auth.profile_password': 'own password', 'auth.request_password_reset': 'own password',
    'preferences.get_favorites': 'own', 'preferences.set_theme': 'own', 'preferences.toggle_favorite': 'own',
    'saved_reports.list_saved_reports': 'own', 'saved_reports.create_saved_report': 'checks the report it names',
    'site.switch': 'checks the site it names',
    # the home page every account lands on
    'viewer.index': 'home', 'viewer.welcome': 'home', 'viewer.viewer_dashboard': 'home, lists only granted reports',
    'viewer.daily_briefing': 'home', 'viewer.yesterday_overview': 'home', 'docs.docs_page': 'help',
    # names of rooms, modalities...: the values of the filter panels; extras check their report
    'api.filter_options': 'filter values', 'hl7_orders.hl7_orders_count': 'two counts, polled by the sidebar',
    'report_23.conflict_count': 'one count, shown on the Super Report',
    # no page permission exists for these: their cards show to every account (operator to decide, 2026-12-17)
    'super_report.super_report_page': 'no permission', 'super_report.super_report': 'no permission',
    'super_report.super_report_filters': 'no permission', 'super_report.super_report_sites': 'no permission',
    'super_report.super_report_snapshots': 'no permission', 'super_report.get_layout': 'own layout',
    'super_report.save_layout': 'own layout', 'super_report.list_saved_reports': 'own',
    'super_report.save_super_report': 'own',
    'capacity_ladder.capacity_ladder_page': 'no permission', 'capacity_ladder.overview': 'no permission',
    'capacity_ladder.detail': 'no permission', 'capacity_ladder.suggestions': 'no permission',
    'ai_alerts.alerts': 'no permission, department totals',
}
OPEN_TO_NOBODY_SIGNED_IN = {
    'auth.login': 'the sign-in page', 'auth.register': 'asks for an account an administrator approves',
    'health.health': 'monitor: version only', 'health.readiness': 'monitor: states only, no detail',
}


@pytest.fixture(scope='module')
def swept(app):
    from db import db
    with app.app_context():
        site = db.session.execute(text("SELECT id FROM sites WHERE is_default")).scalar()
        db.session.execute(text("""
            INSERT INTO users (id, username, password_hash, role, status)
            VALUES (:u, 'sweep_nothing', 'x', 'user', 'active')"""), {'u': UID})
        db.session.execute(text("INSERT INTO user_sites (user_id, site_id) VALUES (:u, :s)"),
                           {'u': UID, 's': site})
        db.session.commit()
    yield app
    with app.app_context():
        db.session.rollback()
        for t in ('user_audit_log WHERE actor_user_id', 'saved_reports WHERE owner_user_id',
                  'user_page_permissions WHERE user_id', 'report_access_control WHERE user_id',
                  'user_sites WHERE user_id', 'users WHERE id'):
            db.session.execute(text(f"DELETE FROM {t} = :u"), {'u': UID})
        db.session.commit()


def _calls(app):
    for rule in app.url_map.iter_rules():
        if rule.endpoint in ('static', 'index'):
            continue
        values = {a: (1 if type(rule._converters[a]).__name__ == 'IntegerConverter' else 'x')
                  for a in rule.arguments}
        with app.test_request_context():
            url = rule.build(values, append_unknown=False)[1]
        for method in sorted(rule.methods & {'GET', 'POST', 'PUT', 'DELETE'}):
            yield rule.endpoint, method, url


def _sweep(app, headers):
    """{endpoint: [(method, status)]} of every call that was let in."""
    client, let_in = app.test_client(), {}
    for endpoint, method, url in _calls(app):
        kwargs = {'json': {}} if method != 'GET' else {}
        try:
            status = client.open(url, method=method, headers=headers, **kwargs).status_code
        except Exception as exc:                       # reached the code behind the check
            status = type(exc).__name__
        if status not in (301, 302, 308, 401, 403, 404, 405):
            let_in.setdefault(endpoint, []).append((method, status))
    return let_in


def test_nothing_ticked_opens_nothing(swept):
    let_in = _sweep(swept, {'X-Test-Uid': str(UID)})
    unexpected = {e: c for e, c in let_in.items() if e not in {**OPEN_TO_ANY_ACCOUNT, **OPEN_TO_NOBODY_SIGNED_IN}}
    assert not unexpected, '\n'.join(f'{e}: {c}' for e, c in sorted(unexpected.items()))


def test_signed_out_opens_nothing(swept):
    let_in = _sweep(swept, {})
    unexpected = {e: c for e, c in let_in.items() if e not in OPEN_TO_NOBODY_SIGNED_IN}
    assert not unexpected, '\n'.join(f'{e}: {c}' for e, c in sorted(unexpected.items()))
