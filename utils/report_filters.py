"""
utils/report_filters.py
-----------------------
The dropdowns of the shared left filter panel (templates/_report_filter_panel.html), ported from
LAUMC on 2026-12-23 (LAUMC item 16, 1d78ff9c). Reports 22, 25 and 36 dropped their own sidebar
copies for that panel, as the Super Report already had.

CHN's version holds only what CHN needs: no sites, no RIS rooms, no ER rule (LAUMC-only). Since
migration 0063 an "AE title" on CHN is the modality group (CLAUDE.md convention 3); the AE filter
is kept on Report 25 because it was there before, reading the same column.

panel_filters() draws each dropdown with the parameter names the report's route already reads,
so the routes' SQL is unchanged. What it fixes: before the first Generate every tick is on, as
before; after it, a tick is on only if it was sent on. The old per-page sidebars drew every tick
checked, so a filter unticked before Generate came back ticked.
"""

# query parameter -> (its "Apply filter" tick, label, /api/filter-options key). The names are
# the ones Reports 25 and 36 read (routes/report_25._sidebar_filters, routes/report_36._filters).
PANEL_FILTERS = {
    "patient_class":    ("class_enabled", "Patient Class",    "classes"),
    "modality":         ("mod_enabled",   "Modality",         "modalities"),
    "aetitle":          ("ae_enabled",    "AE Title",         "aetitles"),
    "patient_location": ("loc_enabled",   "Patient Location", "locations"),
}

# Report 22 reads its own names (f_<x> and f_<x>_active) and takes an Include / Exclude choice
# per filter (<name>_mode).
REPORT_22_FILTERS = {
    "f_class":  ("f_class_active",  "Patient Class", "classes"),
    "f_sex":    ("f_sex_active",    "Sex",           "sex_values"),
    "f_status": ("f_status_active", "Study Status",  "statuses"),
    "f_mod":    ("f_mod_active",    "Modality",      "modalities"),
    "f_ae":     ("f_ae_active",      "AE Title",     "aetitles"),
}


def picked(form_data, field):
    """The values picked in a multi-select filter, blanks dropped, otherwise as sent. Normalise
    them in SQL with picked_sql(), never here: str.strip() also removes tabs and non-breaking
    spaces while SQL TRIM removes spaces only."""
    return sorted({v for v in form_data.getlist(field) if v and v.strip(' ')})


def picked_sql(bind):
    """The values bound to :bind (a list from picked()), trimmed and upper-cased exactly as
    UPPER(TRIM(column)) is, for `UPPER(TRIM(column)) IN <this>`. unnest() of non-empty strings
    holds no NULL, so NOT IN over it is safe too."""
    return f"(SELECT UPPER(TRIM(v)) FROM unnest(CAST(:{bind} AS text[])) AS v)"


def panel_filters(form_data, names=None, specs=PANEL_FILTERS, modes=False):
    """
    The dropdowns for filter_panel(), in the order given (default: every one in specs).
    Options come from /api/filter-options (_header.html); what is chosen now is listed
    already, so it shows as chosen straight away. Before the first Generate every tick is
    on; after it, a tick is on only if it was sent on.

    specs is {parameter: (tick, label, filter-options key)}. modes=True adds the Include /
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
