"""
utils/report_filters.py — shared left-sidebar filter builder for report route modules.

Extracted from routes/report_25.py 2026-07-31 when a second report module
(report_36.py) started needing the exact same filter set — every chart across
both reports must follow the report's left-sidebar filters (date range,
patient class, modality, AE title, patient location, RH-only site scope), and
duplicating this per-file risked the same silent drift that caused the
insert_time/site-scope bugs fixed earlier that session.
"""
from datetime import date
from db import get_report_start_date
from utils.site_db import served_site_id   # the site this database serves (item 13a)

# AE titles that carry reports with no images attached (operator, 2026-09-18).
# Real PACS rows and worth knowing about, but not imaging studies — mixing them
# into the study total inflates every volume chart and every modality breakdown,
# while dropping them loses a number the operator wants to see. A report using this
# list leaves them out of its totals and charts and shows their count on its own.
#
# LAUMCWFM1AR also carries PACS SITE_ID '2', which is not a real site (operator,
# 2026-11-05) and not in the `sites` table. It is excluded by name rather than by
# site, so the rule keeps holding if the AE is ever re-stamped with a known site.
REPORTS_WITHOUT_IMAGES_AES = ('LAUMCWFM1AR',)


# The parameters of the device filter. Since 2026-12-07 (operator, item 5A) its dropdown lists
# RIS room names, one per room, instead of AE titles: picked() turns a room back into the AE
# titles of its devices, so every query keeps comparing storing_ae, and an old address that
# names an AE title (?aetitle=CT99) still works.
AE_FIELDS = ("aetitle", "f_ae")


def picked(form_data, field):
    """
    The values picked in a multi-select sidebar filter, blanks dropped, otherwise as sent.
    For the device filter (AE_FIELDS), a RIS room picked stands for the AE titles in it.

    Normalise them in SQL with picked_sql(), never here: str.strip() also removes tabs,
    line breaks and non-breaking spaces while SQL TRIM removes spaces only, so a value
    cleaned in Python can stop matching the very row the dropdown took it from.
    """
    values = sorted({v for v in form_data.getlist(field) if v and v.strip(' ')})
    if field in AE_FIELDS and values:
        return room_aetitles(values)
    return values


def room_aetitles(values):
    """The AE titles behind the RIS rooms in `values` (/api/filter-options' room_aetitles);
    a value that is not a room (an AE title) is kept as it is."""
    try:
        from db import db
        from routes.report_cache import get_filter_options
        rooms = get_filter_options(db).get("room_aetitles") or {}
    except Exception:                       # no request or no database: the values as sent
        rooms = {}
    out = set()
    for v in values:
        out.update(rooms.get(v) or [v])
    return sorted(out)


# The HIS order locations of the emergency department (operator 2026-12-11): EM, ER and ED, which
# SJH writes with a -J suffix (EM-J, ER-J, ED-J). Matched as a pattern on UPPER(BTRIM(location)).
ER_HIS_LOCATION_RE = '^(EM|ER|ED)(-J)?$'

# The RIS order priorities that make a study urgent wherever its patient is (operator
# 2026-12-22, the customer: "order priority = urgent is urgent too"; all the urgent and emergency
# ones: Urgent, Very Urgent, Emergency, EMERGENCY(STAT), Port. Emergency). Matched, whole words,
# on etl_orders.order_priority, the RIS's SITE_WORKLIST.ORDER_PRIORITY text (migration 0201;
# production since 2026-10-01: Routine 30,274, Urgent 10,101). The RIS steps' priority keys
# (PPS, SPS) are empty there.
URGENT_PRIORITY_RE = r'\m(URGENT|EMERGENCY|STAT)\M'


def er_study_sql(alias="s."):
    """
    SQL condition: the study is an ER study, as Report 38 (the ER dashboard) counts it. Report
    36 leaves these out (operator 2026-12-07, item 2D: ER turnaround is on Report 38), so the
    two reports split the studies with one rule. alias is the prefix of the columns
    study_db_uid, patient_location and patient_class ("s.", or "sub." for Report 25's template);
    never empty. The HIS part is an uncorrelated IN, not an EXISTS: under OR an EXISTS runs once
    per study (and hl7_orders has no index on the trimmed order number); the IN's set, the
    studies ordered from the ER, is worked out once and hashed.

    Either the PACS study says ER (location ER or ER-, or an emergency patient class), or the
    study's HIS order came from the emergency department (ER_HIS_LOCATION_RE, matched through
    the RIS order by HIS order number, as Report 27 matches them). Why both (operator
    2026-12-11, counts of 2026): SJH's PACS writes no location (DEF on 41,559 of 41,808 studies),
    so Report 38 found 1 ER study at SJH against RH's 7,085, while the HIS sent 1,044 SJH orders
    from EM-J / ER-J; at RH too, 490 orders from EM had no ER in PACS. The RIS visit's class has
    no ER (outpatient, inpatient, day case). The HIS covers only the months since its orders
    arrive; before that only the PACS can say.

    Urgent priority (operator 2026-12-22): a study one of whose RIS orders (etl_orders, linked to
    the study by the orders ETL's enrichment) has an urgent or emergency priority
    (URGENT_PRIORITY_RE) is urgent too, whatever its department; and patient class 'E' (HL7's
    Emergency) counts as written, besides the classes holding ER or Emergency.
    """
    if not alias:
        raise ValueError("er_study_sql needs the studies' alias")
    return (f"(UPPER(COALESCE({alias}patient_location, '')) IN ('ER', 'ER-')"
            f" OR UPPER(BTRIM(COALESCE({alias}patient_class, ''))) = 'E'"
            f" OR COALESCE({alias}patient_class, '') ILIKE '%ER%'"
            f" OR COALESCE({alias}patient_class, '') ILIKE '%Emergency%'"
            f" OR {alias}study_db_uid IN (SELECT er_u.study_db_uid FROM etl_orders er_u"
            f" WHERE er_u.study_db_uid IS NOT NULL"
            f" AND UPPER(er_u.order_priority) ~ '{URGENT_PRIORITY_RE}')"
            f" OR {alias}study_db_uid IN (SELECT er_o.study_db_uid FROM etl_orders er_o"
            f" JOIN hl7_orders er_h ON BTRIM(er_h.placer_order_number) = BTRIM(er_o.placer_order_number)"
            f" WHERE er_o.study_db_uid IS NOT NULL"
            f" AND NULLIF(BTRIM(er_o.placer_order_number), '') IS NOT NULL"
            f" AND UPPER(BTRIM(er_h.patient_location)) ~ '{ER_HIS_LOCATION_RE}'))")


def picked_sql(bind):
    """
    The values bound to :bind (a list from picked()), trimmed and upper-cased exactly as
    UPPER(TRIM(column)) is, for `UPPER(TRIM(column)) IN <this>`. Comparing a raw column
    with the raw pick, or an UPPER'd column with it, gave 0 for an AE title stored in
    lower case or with a trailing space (meeting of 2026-11-13). unnest() of non-empty
    strings holds no NULL, so NOT IN over it is safe too.
    """
    return f"(SELECT UPPER(TRIM(v)) FROM unnest(CAST(:{bind} AS text[])) AS v)"


def study_site_sql(param):
    """
    SQL condition: this study belongs to the site bound to :param. For queries that
    must keep studies on unmapped devices, which `m.site_id = :param` alone would drop.
    Needs etl_didb_studies as s and aetitle_modality_map as m (LEFT JOIN is fine).

        physical device    the device's site. The PACS label cannot decide this:
                           double reading stamps RH mammography (SENO1) with site '1',
                           167 of 183 studies in October 2026, all on RH RIS orders.
        gateway (modality  the study's PACS site. A gateway carries traffic for both
        'PACS'), unmapped  sites, so its mapped site says nothing about one study, and
        or no site         an unmapped device has no mapped site to read.
    Since migration 0164 a gateway study whose scanner PACS names has the scanner as its
    storing_ae, so the scanner's mapping decides; only gateway studies without one are left
    to the label.
    """
    pacs_label = f"s.pacs_site_id_raw = (SELECT pacs_site_id FROM sites WHERE id = :{param})"
    return (f"(CASE WHEN m.site_id IS NULL OR m.modality = 'PACS' THEN {pacs_label} "
            f"ELSE m.site_id = :{param} END)")


def rh_device_sql(alias='m'):
    """
    SQL condition for screens that list devices from aetitle_modality_map itself, where
    removing studies changes nothing: leaves out devices mapped to another site (RH only,
    operator 2026-11-05). A device with no site stays, as does every device on an install
    with no default site.
    """
    return f"COALESCE({alias}.site_id = rayd_served_site_id(), TRUE)"


# The standard dropdowns of the shared left panel (templates/_report_filter_panel.html):
# query parameter -> (its "Apply filter" tick, label, /api/filter-options key). The names
# are the ones sidebar_filters() below reads, so a report drawn with panel_filters() and
# filtered with sidebar_filters() can never disagree about a parameter's name.
PANEL_FILTERS = {
    "patient_class":    ("class_enabled", "Patient Class",    "classes"),
    "modality":         ("mod_enabled",   "Modality",         "modalities"),
    "aetitle":          ("ae_enabled",    "RIS Room",         "rooms"),
    "patient_location": ("loc_enabled",   "Patient Location", "locations"),
}


def panel_filters(form_data, names=None, specs=PANEL_FILTERS, modes=False):
    """
    The dropdowns for filter_panel(), in the order given (default: every one in specs).
    Options come from /api/filter-options (_header.html); what is chosen now is listed
    already, so it shows as chosen straight away. Before the first Generate every tick is
    on, as the old per-page panels had it; after it, a tick is on only if it was sent on.

    specs is {parameter: (tick, label, filter-options key)}, PANEL_FILTERS unless a report
    reads other names (Report 22's f_mod / f_mod_active). modes=True adds the Include /
    Exclude choice, sent as <parameter>_mode.
    """
    fresh = "start_date" not in form_data
    out = []
    for name in (names or tuple(specs)):
        toggle, label, key = specs[name]
        selected = [v for v in form_data.getlist(name) if v]
        f = {"name": name, "toggle": toggle, "label": label, "key": key,
             "values": [(v, v) for v in selected], "selected": selected,
             "enabled": fresh or form_data.get(toggle) == "on"}
        if modes:
            f["mode_name"] = f"{name}_mode"
            f["mode"] = "exclude" if form_data.get(f"{name}_mode") == "exclude" else "include"
        out.append(f)
    return out


def check_dates(values, names=("start_date", "end_date")):
    """A date that is not one is a 400, never a 500 or a silent empty page (rule 11)."""
    from flask import abort
    for name in names:
        value = values.get(name)
        if value:
            try:
                date.fromisoformat(value)
            except ValueError:
                abort(400, "Dates must look like 2026-11-05")


def sidebar_filters(form_data, exclude_er=False):
    """
    exclude_er=True leaves out ER studies (er_study_sql; Report 36, item 2D).

    Left-sidebar filter set (date range, patient class, modality, AE title,
    patient location) plus the RH-only site scope. Mirrors the report_template
    wrapper query's own where_clauses/_sec_filters construction (that one stays
    inline in get_gold_standard_data since it filters unaliased report_template
    columns, not s./m.) -- this is for any other per-section query built against
    etl_didb_studies (aliased s, LEFT JOIN aetitle_modality_map aliased m).

    Returns (params, clause, start, end) -- clause is a SQL fragment to append
    after a WHERE, referencing s.* and m.* (callers must LEFT JOIN
    aetitle_modality_map m ON UPPER(TRIM(m.aetitle)) = UPPER(TRIM(s.storing_ae))).
    """
    go_live = get_report_start_date()
    start = form_data.get("start_date") or (go_live.strftime("%Y-%m-%d") if go_live else "2024-01-01")
    end = form_data.get("end_date") or date.today().strftime("%Y-%m-%d")
    params = {"start": start, "end": end}
    clause = ""

    # Every pick is normalised in SQL the way its column is (picked_sql).
    for field, enabled, bind, column in (
        ("patient_class",    "class_enabled", "classes",    "s.patient_class"),
        ("modality",         "mod_enabled",   "modalities", "m.modality"),
        ("aetitle",          "ae_enabled",    "aetitles",   "s.storing_ae"),
        ("patient_location", "loc_enabled",   "locations",  "s.patient_location"),
    ):
        if form_data.get(enabled) == "on" and picked(form_data, field):
            params[bind] = picked(form_data, field)
            clause += f" AND UPPER(TRIM({column})) IN {picked_sql(bind)}"

    rh_site_id = served_site_id()
    if rh_site_id is not None:
        params["rh_site_id"] = rh_site_id
        clause += " AND m.site_id = :rh_site_id"

    if exclude_er:
        clause += f" AND NOT {er_study_sql('s.')}"

    return params, clause, start, end
