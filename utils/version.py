"""
utils/version.py — which code is running, for the footer and /health (support handover V5).

update.sh writes VERSION at the top of the installation before building the image:
    line 1  "<commit, 8 characters> <commit date dd/mm/yyyy>"
    line 2  "branch <branch>, deployed <dd/mm/yyyy HH:MM>"
The Dockerfile copies it into the image with the code. On a laptop without VERSION the git
checkout answers; elsewhere "unknown". Read once per process: the code cannot change under it.
"""
import os
import subprocess
from functools import lru_cache

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@lru_cache(maxsize=1)
def version_info():
    """{'version': '5bfd5350 02/12/2026', 'detail': 'branch LAUMC, deployed ...'}"""
    path = os.path.join(_ROOT, 'VERSION')
    try:
        with open(path, encoding='utf-8') as f:
            lines = [l.strip() for l in f.read().splitlines() if l.strip()]
        if lines:
            return {'version': lines[0], 'detail': lines[1] if len(lines) > 1 else ''}
    except OSError:
        pass
    try:
        out = subprocess.run(
            ['git', '-C', _ROOT, 'log', '-1', '--format=%h %cd', '--abbrev=8',
             '--date=format:%d/%m/%Y'],
            capture_output=True, text=True, timeout=3)
        if out.returncode == 0 and out.stdout.strip():
            return {'version': out.stdout.strip(), 'detail': 'git checkout (no VERSION file)'}
    except Exception:
        pass
    return {'version': 'unknown', 'detail': ''}
