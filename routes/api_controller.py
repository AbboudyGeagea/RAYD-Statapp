import logging

from flask import Blueprint, jsonify, request
from flask_login import current_user, login_required
from db import db

# POST /api/reports was removed on 2026-12-14 (security review): its auth_required checked a
# session['logged_in'] that nothing sets, it called a db.get_report_data that does not exist,
# nothing called it, and it never checked report access.

# Define the Blueprint
api_bp = Blueprint('api', __name__, url_prefix='/api')


@api_bp.route('/filter-options')
@login_required
def filter_options():
    """
    Returns all dropdown values used by report filter panels.
    Cached server-side for 5 minutes — called once by the page via JS
    instead of blocking the initial server render.

    ?keys=technicians,modalities : the keys of the page's own dropdowns; the ones only one
    report needs (report_cache.EXTRA_OPTIONS) are read only when a page names them.
    """
    from routes.report_cache import EXTRA_OPTIONS, get_extra_options, get_filter_options
    from utils.roles import can_open_report
    keys = [k for k in (request.args.get('keys') or '').split(',')
            if k in EXTRA_OPTIONS and can_open_report(current_user, EXTRA_OPTIONS[k][0])]
    try:
        return jsonify({**get_filter_options(db), **get_extra_options(db, keys)})
    except Exception:
        db.session.rollback()
        logging.getLogger(__name__).exception("api: filter options failed")
        return jsonify({"classes": [], "locations": [], "statuses": [],
                        "aetitles": [], "modalities": [], "sex_values": [],
                        "rooms": [], "room_aetitles": {}, "error": "The filter values could not be read."})
