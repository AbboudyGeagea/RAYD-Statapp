// static/js/oru_checks.js — "Check the Findings" on the ORU page (migration 0193, 2026-12-13).
// A radiologist picks a finding, reads random reports the NLP labelled with it, one at a time,
// and says whether the report does say it. Server: /oru/checks (routes/oru_analytics.py,
// utils/oru_checks.py). Keys while a report is shown: R right, W wrong, U not sure, S skip.
(function () {
    'use strict';
    const H = s => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
                                   .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    const REASONS = [['negated', 'Says it is absent'], ['history', 'Old or treated'],
                     ['other_meaning', 'Means something else'], ['other', 'Other']];
    const state = {open: false, data: null, label: null, report: null, skip: [], done: 0, busy: false};

    function orcToggle() {
        const body = document.getElementById('checks-body'), btn = document.getElementById('checks-toggle');
        state.open = !state.open;
        body.style.display = state.open ? '' : 'none';
        btn.setAttribute('aria-expanded', String(state.open));
        btn.innerHTML = state.open ? '<i class="bi bi-chevron-up" aria-hidden="true"></i> Close'
                                   : '<i class="bi bi-chevron-down" aria-hidden="true"></i> Open';
        if (state.open && !state.data) loadSummary();
    }

    function loadSummary() {
        return fetch('/oru/checks').then(r => r.json()).then(d => {
            state.data = d;
            renderSummary(d);
        }).catch(() => {
            document.getElementById('checks-summary').innerHTML = '<div class="empty-state">Could not be loaded.</div>';
        });
    }

    // the share of the NLP's labels that are right; grey until 20 right-or-wrong checks
    function precisionCell(r) {
        if (r.precision === null || r.precision === undefined) return '<span style="color:var(--muted)">—</span>';
        const n = r.right + r.wrong;
        const color = n < 20 ? 'var(--muted)' : r.precision >= 90 ? 'var(--success)'
                    : r.precision >= 75 ? 'var(--warning)' : 'var(--critical)';
        return `<span style="font-weight:800;color:${color}" title="${n < 20 ? 'Fewer than 20 checks: not yet reliable' : ''}">${r.precision.toFixed(1)}%</span>`;
    }

    function reasonsCell(r) {
        const names = Object.fromEntries(REASONS);
        const parts = Object.entries(r.reasons || {}).sort((a, b) => b[1] - a[1])
            .map(([k, n]) => `${H(names[k] || k)} ${n}`);
        return parts.length ? `<span style="font-size:10.5px">${parts.join(', ')}</span>` : '';
    }

    function renderSummary(d) {
        const el = document.getElementById('checks-summary');
        const rows = (d.labels || []);
        if (!rows.length) { el.innerHTML = '<div class="empty-state">No finding read by the NLP yet.</div>'; return; }
        const target = d.target || 50;
        el.innerHTML = `<table class="crit-table"><thead><tr>
              <th scope="col">Finding</th><th scope="col" style="text-align:right">Reports</th>
              <th scope="col">Checked</th><th scope="col" style="text-align:right">Right</th>
              <th scope="col" style="text-align:right">Wrong</th><th scope="col" style="text-align:right">Not sure</th>
              <th scope="col" style="text-align:right">NLP right</th><th scope="col">Why wrong</th>
              <th scope="col"><span class="sr-only">Check</span></th></tr></thead><tbody>
            ${rows.map(r => {
                const pct = Math.min(100, 100 * r.checked / target);
                return `<tr>
                  <td style="font-weight:700;color:var(--text)">${H(r.label)}${r.critical
                      ? ' <span style="font-size:9px;font-weight:800;color:var(--critical)">CRITICAL</span>' : ''}</td>
                  <td style="text-align:right">${r.reports.toLocaleString()}</td>
                  <td style="min-width:110px"><div style="font-size:10.5px;font-weight:700">${r.checked} / ${target}</div>
                      <div style="height:4px;background:var(--border);border-radius:2px;margin-top:3px">
                        <div style="height:4px;width:${pct}%;background:var(--success);border-radius:2px"></div></div></td>
                  <td style="text-align:right">${r.right}</td><td style="text-align:right">${r.wrong}</td>
                  <td style="text-align:right">${r.unsure}</td>
                  <td style="text-align:right">${precisionCell(r)}</td>
                  <td>${reasonsCell(r)}</td>
                  <td><button type="button" class="export-btn" data-orc-label="${H(r.label)}">
                      <i class="bi bi-play-fill" aria-hidden="true"></i> Check</button></td></tr>`;
            }).join('')}</tbody></table>`;
        el.querySelectorAll('[data-orc-label]').forEach(b => b.addEventListener('click', () => start(b.dataset.orcLabel)));
    }

    function start(label) {
        state.label = label; state.skip = []; state.done = 0;
        document.getElementById('checks-card').scrollIntoView({behavior: 'smooth', block: 'start'});
        next();
    }

    function stop() {
        state.label = null; state.report = null;
        document.getElementById('checks-review').style.display = 'none';
        loadSummary();
    }

    function next() {
        const box = document.getElementById('checks-review');
        box.style.display = '';
        box.innerHTML = '<div class="empty-state">Loading a report…</div>';
        const q = new URLSearchParams({label: state.label, skip: state.skip.join(',')});
        fetch('/oru/checks/next?' + q).then(r => r.json()).then(d => {
            state.report = d.report;
            renderReport();
        }).catch(() => { box.innerHTML = '<div class="empty-state">Could not be loaded.</div>'; });
    }

    // the label's phrases marked in the text, longest first (escaped before marking)
    function highlight(text, phrases) {
        let html = H(text);
        const words = (phrases || []).filter(Boolean).map(p => H(p).replace(/[.*+?^${}()|[\]\\]/g, '\\$&'));
        if (!words.length) return html;
        const re = new RegExp(`\\b(${words.join('|')})\\b`, 'gi');
        return html.replace(re, '<mark style="background:rgba(234,179,8,.35);color:inherit;border-radius:3px;padding:0 2px">$1</mark>');
    }

    function counts() {
        const row = ((state.data && state.data.labels) || []).find(r => r.label === state.label);
        return row ? row.checked + state.done : state.done;
    }

    function renderReport() {
        const box = document.getElementById('checks-review'), r = state.report;
        const head = `<div style="display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;margin-bottom:10px">
            <div style="font-size:13px;font-weight:800;color:var(--text)">${H(state.label)}
              <span style="font-size:11px;font-weight:700;color:var(--muted);margin-left:8px">${counts()} of ${(state.data && state.data.target) || 50} checked</span></div>
            <button type="button" class="export-btn" id="orc-stop"><i class="bi bi-x-lg" aria-hidden="true"></i> Done</button></div>`;
        if (!r) {
            box.innerHTML = head + `<div class="empty-state">No report left to check for this finding${state.skip.length ? ' (except the ones skipped)' : ''}.</div>`;
            document.getElementById('orc-stop').addEventListener('click', stop);
            return;
        }
        const meta = [r.date ? r.date.slice(0, 10).split('-').reverse().join('/') : null, r.procedure, r.modality,
                      r.accession ? 'Accession ' + r.accession : null].filter(Boolean).map(H).join(' · ');
        const others = (r.labels || []).filter(l => l !== state.label);
        box.innerHTML = head + `
            <div style="font-size:10.5px;color:var(--muted);margin-bottom:8px">${meta}${others.length
                ? ` · also found: ${others.map(H).join(', ')}` : ''}</div>
            ${r.impression ? `<div style="font-size:10px;font-weight:800;letter-spacing:.1em;text-transform:uppercase;color:var(--muted)">Impression</div>
              <div style="font-size:12.5px;line-height:1.55;margin:4px 0 10px;white-space:pre-wrap">${highlight(r.impression, r.phrases)}</div>` : ''}
            <details ${r.impression ? '' : 'open'}><summary style="font-size:10px;font-weight:800;letter-spacing:.1em;text-transform:uppercase;color:var(--muted);cursor:pointer">Whole report</summary>
              <div style="font-size:12px;line-height:1.55;margin-top:6px;white-space:pre-wrap;max-height:320px;overflow-y:auto">${highlight(r.report_text, r.phrases)}</div></details>
            <div style="margin-top:14px;font-size:12px;font-weight:700;color:var(--text)">Does this report say the patient has <u>${H(state.label)}</u> now?</div>
            <div id="orc-buttons" style="display:flex;gap:8px;flex-wrap:wrap;margin-top:8px">
              <button type="button" class="export-btn" data-v="right" style="border-color:var(--success);color:var(--success)"><i class="bi bi-check-lg" aria-hidden="true"></i> Right (R)</button>
              <button type="button" class="export-btn" data-v="wrong" style="border-color:var(--critical);color:var(--critical)"><i class="bi bi-x-lg" aria-hidden="true"></i> Wrong (W)</button>
              <button type="button" class="export-btn" data-v="unsure"><i class="bi bi-question-lg" aria-hidden="true"></i> Not sure (U)</button>
              <button type="button" class="export-btn" data-v="skip" style="margin-left:auto"><i class="bi bi-skip-forward" aria-hidden="true"></i> Skip (S)</button>
            </div>
            <div id="orc-reasons" style="display:none;gap:8px;flex-wrap:wrap;margin-top:8px;align-items:center">
              <span style="font-size:10.5px;color:var(--muted);font-weight:700">Why?</span>
              ${REASONS.map(([k, t]) => `<button type="button" class="export-btn" data-reason="${k}">${H(t)}</button>`).join('')}
            </div>
            <div id="orc-error" style="color:var(--critical);font-size:11px;margin-top:6px"></div>`;
        document.getElementById('orc-stop').addEventListener('click', stop);
        box.querySelectorAll('[data-v]').forEach(b => b.addEventListener('click', () => answer(b.dataset.v)));
        box.querySelectorAll('[data-reason]').forEach(b => b.addEventListener('click', () => save('wrong', b.dataset.reason)));
    }

    function answer(v) {
        if (!state.report || state.busy) return;
        if (v === 'skip') { state.skip.push(state.report.report_id); next(); return; }
        if (v === 'wrong') { document.getElementById('orc-reasons').style.display = 'flex'; return; }
        save(v, null);
    }

    function save(verdict, reason) {
        if (state.busy) return;
        state.busy = true;
        fetch('/oru/checks', {method: 'POST', headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({report_id: state.report.report_id, label: state.label, verdict, reason})})
            .then(r => r.json().then(d => ({ok: r.ok, d})))
            .then(({ok, d}) => {
                state.busy = false;
                if (!ok) { document.getElementById('orc-error').textContent = d.error || 'Not saved'; return; }
                state.done += 1;
                next();
            })
            .catch(() => { state.busy = false; document.getElementById('orc-error').textContent = 'Not saved: no connection'; });
    }

    document.addEventListener('keydown', e => {
        if (!state.report || !state.label || e.ctrlKey || e.metaKey || e.altKey) return;
        if (/^(INPUT|TEXTAREA|SELECT)$/.test((e.target && e.target.tagName) || '')) return;
        const v = {r: 'right', w: 'wrong', u: 'unsure', s: 'skip'}[e.key.toLowerCase()];
        if (v) { e.preventDefault(); answer(v); }
    });

    window.orcToggle = orcToggle;
    window._orc = {highlight, precisionCell, renderSummary, state};    // for tests
})();
