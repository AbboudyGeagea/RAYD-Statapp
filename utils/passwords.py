"""
utils/passwords.py
------------------
The one password rule, for every place a password is set: registration, a change of one's
own password, an account an administrator creates or resets, the demo account (security
review, 2026-12-14; it was "at least 6 characters", checked in five places).

Length over composition, as NIST SP 800-63B advises: at least MIN_LENGTH characters, not the
username, not one of the passwords every guessing list starts with, and, on a change, not the
password the account already has. No rule about digits or symbols: those make people write
passwords down without making them harder to guess.
"""
from werkzeug.security import check_password_hash

MIN_LENGTH = 10
MAX_LENGTH = 128

_COMMON = frozenset({
    '1234567890', '12345678910', '0123456789', '1111111111', '0000000000', 'qwertyuiop',
    'password12', 'password123', 'password1234', 'passw0rd123', 'iloveyou12', 'abcdefghij',
    'abc1234567', 'qwerty1234', 'qwerty12345', 'admin12345', 'admin123456', 'welcome123',
    'letmein123', 'changeme123', 'administrator', 'superuser1', 'radiology1', 'radiology123',
    'hospital123', 'intermedic', 'intermedic1', 'intermedic123', 'rayd123456', 'laumc12345',
})

HINT = f"At least {MIN_LENGTH} characters"


def password_problem(password, username=None, current_hash=None):
    """Why password cannot be used, as a sentence for the screen; None when it can."""
    password = password or ''
    if len(password) < MIN_LENGTH:
        return f'The password must be at least {MIN_LENGTH} characters.'
    if len(password) > MAX_LENGTH:
        return f'The password must be at most {MAX_LENGTH} characters.'
    lowered = password.lower()
    if username and lowered == str(username).strip().lower():
        return 'The password cannot be the username.'
    if lowered in _COMMON or len(set(password)) <= 2:
        return 'That password is too easy to guess. Choose another.'
    if current_hash and check_password_hash(current_hash, password):
        return 'Choose a password different from the current one.'
    return None
