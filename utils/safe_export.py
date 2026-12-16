"""
utils/safe_export.py
--------------------
What every CSV / Excel download goes through (security review, 2026-12-14).

csv_cell / csv_row   A text cell that starts with = + - @ (or a tab / carriage return) is run
                     as a formula by Excel and LibreOffice when the file is opened. The values
                     come from the PACS, the RIS and HL7 (a description, a referrer's name, a
                     room label), so a value typed there must reach the reader as text: such a
                     cell gets a leading apostrophe. Numbers, dates and None are left as they
                     are, so a negative number stays a number.

attachment           The Content-Disposition header of a download. The file name is built from
                     request values (a status, a modality, the dates): anything but letters,
                     digits, dot, dash and underscore becomes '_', so a value can neither end
                     the header nor add another one.

XLSX_TEXT_SAFE       xlsxwriter options that keep text as text: what Workbook(...) and
                     pd.ExcelWriter(..., engine_kwargs={'options': XLSX_TEXT_SAFE}) take.
"""
import re

_FORMULA_START = ('=', '+', '-', '@', '\t', '\r')
_UNSAFE_NAME = re.compile(r'[^A-Za-z0-9._-]+')

XLSX_TEXT_SAFE = {'strings_to_formulas': False, 'strings_to_urls': False,
                  'strings_to_numbers': False}


def csv_cell(value):
    if isinstance(value, str) and value.startswith(_FORMULA_START):
        return "'" + value
    return value


def csv_row(values):
    return [csv_cell(v) for v in values]


def csv_frame(df):
    """A copy of a pandas frame for to_csv(), its text cells through csv_cell."""
    out = df.copy()
    for col in out.columns:
        if out[col].dtype.kind == 'O':
            out[col] = out[col].map(csv_cell)
    return out


def safe_filename(name, default='export'):
    cleaned = _UNSAFE_NAME.sub('_', str(name or '')).strip('._')[:120]
    return cleaned or default


def attachment(name, default='export'):
    return f'attachment; filename="{safe_filename(name, default)}"'
