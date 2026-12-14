# routes/registry.py
import json
import logging
from datetime import date
from .auth_controller    import auth_bp
from .admin_controller   import admin_bp
from .viewer_controller  import viewer_bp
from .mapping_controller import mapping_bp
from .saved_reports      import saved_reports_bp
# Report modules self-register on import — just import them to trigger registration
import routes.report_22   # noqa: F401
import routes.report_23   # noqa: F401
import routes.report_25   # noqa: F401
import routes.report_27   # noqa: F401
import routes.report_29   # noqa: F401
import routes.report_30   # noqa: F401
import routes.report_32   # noqa: F401
import routes.report_33   # noqa: F401
import routes.report_34   # noqa: F401
import routes.report_35   # noqa: F401
import routes.report_36   # noqa: F401
import routes.report_37   # noqa: F401
import routes.report_38   # noqa: F401  (the ER dashboard, until 2026-11-14 /er)
import routes.report_39   # noqa: F401  (staff status, item 9)
import routes.report_40   # noqa: F401  (patient schedule lead time, item 21)
import routes.report_41   # noqa: F401  (report turnaround by patient type, Urgent / IN / OUT)
from routes.report_registry import get_all_reports, get_report_ids
from routes.api_controller   import api_bp
from routes.hl7_orders       import hl7_orders_bp
from routes.etl_gear_route   import etl_gear_bp
from routes.report_ai        import report_ai_bp
from routes.super_report     import super_report_bp
from routes.capacity_ladder  import capacity_ladder_bp
from routes.live_feed        import live_feed_bp
from routes.preferences      import preferences_bp
from routes.docs             import docs_bp
from routes.oru_analytics    import oru_bp
from routes.db_manager       import db_manager_bp
from routes.referring_intel  import referring_intel_bp
from routes.financial_config    import financial_config_bp
from routes.financial_dashboard import financial_dashboard_bp
from routes.groups_route        import groups_bp
from routes.worklists           import worklists_bp
from routes.health_bp           import health_bp
from routes.resource_monitor    import resource_monitor_bp
from routes.crn_admin           import crn_admin_bp
from routes.brayn_console       import brayn_bp

logger = logging.getLogger("REGISTRY")

# ── Default license (everything ON, no limits) ───────────────
# Reports list is populated dynamically from registered reports
DEFAULT_LICENSE = {
    "tier": "enterprise",
    "reports": get_report_ids(),
    # ── Tier 1: Essential ────────────────────────────────────
    "export":          True,
    "adapter_mapper":  True,   # DB Manager (admin config)
    # ── Tier 2: Professional ─────────────────────────────────
    "hl7_orders":      True,
    "oru_analytics":   True,   # Report Intelligence
    "custom_reports":  True,
    "cd_print":        False,  # LAUMC: module removed
    "er_dashboard":    True,
    "capacity_ladder": True,
    "saved_reports":   True,
    "super_report":    True,
    "referring_intel": True,
    # ── Tier 3: Enterprise ───────────────────────────────────
    "financial":       True,   # Revenue Intelligence
    "scheduling":      False,  # LAUMC: module removed
    "live_feed":       True,
    "patient_portal":  False,  # LAUMC: module removed
    "ai_report":       True,
    # ── Limits (0 = unlimited) ───────────────────────────────
    "max_users":              0,
    "max_sessions":           0,
    "expires":                "",
    "max_studies_per_report": 0,
}

# ── Tier presets (used by install.sh) ────────────────────────
#
#  Essential    — core operations: viewer dashboard, all reports, ETL,
#                 user management, activity log, modality/procedure config
#  Professional — + HL7 orders, report intelligence, custom reports,
#                 patient CD log, ER dashboard, capacity ladder, saved reports
#  Enterprise   — + revenue intelligence, scheduling, live AE status, patient portal
#
TIER_PRESETS = {
    "essential": {
        "tier": "essential",
        "reports": get_report_ids(),
        "export":          True,
        "adapter_mapper":  True,
        "hl7_orders":      False,
        "oru_analytics":   False,
        "custom_reports":  False,
        "cd_print":        False,
        "er_dashboard":    False,
        "capacity_ladder": False,
        "saved_reports":   False,
        "super_report":    False,
        "referring_intel": False,
        "financial":       False,
        "scheduling":      False,
        "live_feed":       False,
        "patient_portal":  False,
        "ai_report":       False,
        "max_users":              0,
        "max_sessions":           0,
        "expires":                "",
        "max_studies_per_report": 0,
    },
    "professional": {
        "tier": "professional",
        "reports": get_report_ids(),
        "export":          True,
        "adapter_mapper":  True,
        "hl7_orders":      True,
        "oru_analytics":   True,
        "custom_reports":  True,
        "cd_print":        False,  # LAUMC: module removed
        "er_dashboard":    True,
        "capacity_ladder": True,
        "saved_reports":   True,
        "super_report":    True,
        "referring_intel": True,
        "financial":       False,
        "scheduling":      False,
        "live_feed":       False,
        "patient_portal":  False,
        "ai_report":       False,
        "max_users":              0,
        "max_sessions":           0,
        "expires":                "",
        "max_studies_per_report": 0,
    },
    "enterprise": DEFAULT_LICENSE.copy(),
}


def _load_license(app):
    """Read license JSON from settings table. Falls back to full access."""
    try:
        from sqlalchemy import text
        from db import db
        with app.app_context():
            row = db.session.execute(
                text("SELECT value FROM settings WHERE key = 'license'")
            ).fetchone()
            if row:
                lic = json.loads(row[0])
                merged = DEFAULT_LICENSE.copy()
                merged.update(lic)
                return merged
    except Exception as e:
        logger.warning(f"Could not load license: {e}")
    return DEFAULT_LICENSE.copy()


def check_license_limit(app, check):
    """
    Runtime license checks called from routes.
    Returns (ok: bool, message: str).

    Usage:
        ok, msg = check_license_limit(current_app, 'export')
        if not ok: return jsonify(error=msg), 403
    """
    lic = app.config.get('LICENSE', DEFAULT_LICENSE)

    # ── Expiry ────────────────────────────────────────────
    if check == 'expired' or check != 'expired':
        exp = lic.get('expires', '')
        if exp:
            try:
                if date.today() > date.fromisoformat(exp):
                    return False, f"License expired on {exp}. Contact your vendor."
            except ValueError:
                pass

    if check == 'export':
        if not lic.get('export', False):
            return False, "Export is not included in your license tier."

    elif check == 'max_users':
        limit = lic.get('max_users', 0)
        if limit > 0:
            from db import User, db
            count = db.session.execute(
                __import__('sqlalchemy').text("SELECT COUNT(*) FROM users")
            ).scalar()
            if count >= limit:
                return False, f"User limit reached ({limit}). Upgrade your license to add more users."

    elif check == 'max_sessions':
        limit = lic.get('max_sessions', 0)
        if limit > 0:
            from db import db
            count = db.session.execute(
                __import__('sqlalchemy').text("SELECT COUNT(*) FROM active_sessions")
            ).scalar()
            if count >= limit:
                return False, f"All {limit} concurrent seats are in use. Try again later or upgrade your license."

    elif check == 'report':
        # Pass report_id as second arg via check_license_limit(app, 'report:25')
        pass

    return True, ""


def check_report_licensed(app, report_id):
    """Check if a specific report ID is licensed."""
    lic = app.config.get('LICENSE', DEFAULT_LICENSE)
    exp = lic.get('expires', '')
    if exp:
        try:
            if date.today() > date.fromisoformat(exp):
                return False, f"License expired on {exp}."
        except ValueError:
            pass
    if report_id not in lic.get('reports', []):
        return False, f"Report {report_id} is not included in your license."
    return True, ""


def get_study_limit(app):
    """Return max studies per report, or 0 for unlimited."""
    lic = app.config.get('LICENSE', DEFAULT_LICENSE)
    return lic.get('max_studies_per_report', 0)


def _register_not_licensed_route(app, url, feature_name, tier):
    """Register a stub route that renders the 'not licensed' page instead of a 404."""
    from flask import render_template
    from flask_login import login_required
    # Use url as part of the endpoint name to avoid conflicts
    endpoint = f"not_licensed_{url.replace('/', '_').strip('_')}"
    def _view():
        return render_template('not_licensed.html', feature_name=feature_name, tier=tier), 403
    _view.__name__ = endpoint
    app.add_url_rule(url, endpoint=endpoint, view_func=login_required(_view))


def register_blueprints(app):
    lic = _load_license(app)
    app.config['LICENSE'] = lic
    logger.info(f"License tier: {lic.get('tier', 'unknown')} — reports: {lic.get('reports', [])}")

    # ── Check expiry at startup ───────────────────────────────
    exp = lic.get('expires', '')
    if exp:
        try:
            if date.today() > date.fromisoformat(exp):
                logger.warning(f"LICENSE EXPIRED on {exp} — running in restricted mode")
        except ValueError:
            pass

    # ── Core (always registered) ──────────────────────────────
    app.register_blueprint(health_bp)
    app.register_blueprint(resource_monitor_bp)
    app.register_blueprint(api_bp)
    app.register_blueprint(auth_bp)
    app.register_blueprint(admin_bp,         url_prefix='/admin')
    app.register_blueprint(viewer_bp,        url_prefix='/viewer')
    app.register_blueprint(mapping_bp)
    app.register_blueprint(preferences_bp)
    app.register_blueprint(docs_bp)
    app.register_blueprint(etl_gear_bp)
    app.register_blueprint(financial_config_bp)   # admin config — always on
    app.register_blueprint(groups_bp)
    app.register_blueprint(crn_admin_bp)
    app.register_blueprint(brayn_bp)              # BRAYN console, admin only
    from routes.email_server import email_server_bp
    app.register_blueprint(email_server_bp)       # the mail server every feature sends through, admin only
    from routes.system_status import system_status_bp
    app.register_blueprint(system_status_bp)      # health checks, alert emails, recent changes (support handover)
    from routes.site_controller import site_bp
    app.register_blueprint(site_bp)               # the site switch in the header (item 13a)

    # ── Licensed reports (auto-discovered from report_registry) ─
    licensed_reports = lic.get('reports', [])
    for rid, reg in get_all_reports().items():
        if rid in licensed_reports:
            app.register_blueprint(reg['bp'])
            logger.info(f"  Report {rid}: enabled")
        else:
            logger.info(f"  Report {rid}: not licensed — skipped")

    # ── Licensed features ─────────────────────────────────────
    # Each entry: feature_key → (blueprint, kwargs, [(fallback_url, display_name), ...])
    # Fallback routes show a "not licensed" page instead of a 404.
    feature_map = {
        # ── Tier 1: Essential ────────────────────────────────
        'adapter_mapper':  (db_manager_bp,        {}, [('/admin/db-manager',            'DB Manager')]),
        # 'floor_plan' (Admin > Floor Plan) removed 2026-11-19 (operator): the Live board is
        # a fitted grid of rooms on a wall TV, no floor plan.
        # ── Tier 2: Professional ─────────────────────────────
        'hl7_orders':      (hl7_orders_bp,       {}, [('/hl7/orders',                  'HL7 Orders')]),
        'oru_analytics':   (oru_bp,              {}, [('/oru',                         'Report Intelligence')]),
        # Report Composer took Custom Reports' place (and its licence key and page
        # permission, so licences, role defaults and grants carry over unchanged).
        'custom_reports':  (worklists_bp,        {}, [('/report-composer',             'Report Composer'),
                                                      ('/worklists',                   'Report Composer'),
                                                      ('/reports/custom',              'Report Composer')]),
        # 'er_dashboard' became Report 38 (2026-11-14): licensed through 'reports' like
        # every report, opened at /viewer/38; /er redirects there.
        'capacity_ladder': (capacity_ladder_bp,  {}, [('/viewer/capacity-ladder',      'Capacity Ladder')]),
        'saved_reports':   (saved_reports_bp,    {'url_prefix': '/saved'}, []),
        'super_report':    (super_report_bp,     {}, [('/viewer/super-report-page',    'Super Report'),
                                                      ('/viewer/super-report',         'Super Report')]),
        'referring_intel': (referring_intel_bp,  {}, [('/viewer/referring-intel',      'Referring Intel')]),
        # ── Tier 3: Enterprise ───────────────────────────────
        'financial':       (financial_dashboard_bp, {}, [('/revenue',                  'Revenue Intelligence')]),
        'ai_report':       (report_ai_bp,        {}, [('/report/ai',                  'AI Report')]),
    }
    for feature, (bp, kwargs, fallbacks) in feature_map.items():
        if lic.get(feature, False):
            app.register_blueprint(bp, **kwargs)
            logger.info(f"  {feature}: enabled")
        else:
            logger.info(f"  {feature}: not licensed — skipped")
            # Register stub routes so users see a clear message instead of 404
            tier = lic.get('tier', 'current')
            for url, display_name in fallbacks:
                _register_not_licensed_route(app, url, display_name, tier)

    # ── Patient Portal: module REMOVED at LAUMC (routes physically absent) ──
    # ── Patient CD Log: module REMOVED at LAUMC (routes physically absent, 2026-07-26) ──

    # ── Live AE Feed (Enterprise — license + config flag) ────────
    if lic.get('live_feed', False) and app.config.get("LIVE_FEED_ENABLED", True):
        app.register_blueprint(live_feed_bp)
        # The Live Department board on BRAYN's ladder, which /viewer/live now opens.
        from routes.department_board import department_board_bp
        app.register_blueprint(department_board_bp)
        logger.info("  live_feed: enabled")
    else:
        logger.info("  live_feed: not licensed — skipped")

    # ── Scheduling: module REMOVED at LAUMC (routes physically absent) ──

    # ── AI Alerts (always on — pure SQL anomaly detection) ────────
    from routes.ai_alerts import ai_alerts_bp
    app.register_blueprint(ai_alerts_bp)
    logger.info("  ai_alerts: enabled")

    # ── Saved filter presets of the numbered reports (always on; each report's own access) ──
    from routes.report_presets import report_presets_bp
    app.register_blueprint(report_presets_bp)
    logger.info("  report_presets: enabled")

    # ── Inject license into templates ─────────────────────────
    @app.context_processor
    def inject_license():
        return {
            "license":              lic,
        }
