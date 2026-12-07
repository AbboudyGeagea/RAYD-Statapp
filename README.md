# RAYD — radiology statistics for LAUMC

RAYD reads the hospital's PACS and RIS every night and the HL7 messages all day, and shows the
radiology department's reports and dashboards in a web browser.

Installed on the server at `/opt/rayd`, as four Docker containers: `rayd_proxy` (web, HTTPS),
`rayd_service` (the application and the HL7 listener on port 6661), `rayd_nlp` (report analysis)
and `rayd_db` (PostgreSQL: one database per hospital).

## Support

| To | Do |
|----|----|
| See if everything works | RAYD: Administration > **System Status**. On the server: `sudo bash /opt/rayd/scripts/healthcheck.sh` |
| Send CHT what they need | `sudo bash /opt/rayd/scripts/support_bundle.sh` (no patient data) |
| Update RAYD (when CHT asks) | `cd /opt/rayd && sudo bash update.sh LAUMC` |
| Undo the last update | `sudo bash /opt/rayd/update.sh --rollback` (add `--with-database` to restore the databases too) |
| Back up now / list backups | `sudo bash /opt/rayd/scripts/backup.sh` / `... backup.sh list` (nightly at 02:00 by itself: small, without the per-image PACS rows; complete on Sundays, or `backup.sh full`) |
| Restore a backup | `sudo bash /opt/rayd/scripts/restore.sh list`, then `restore.sh <backup>` — read its first lines first |

The support guide (how RAYD runs, daily checks, troubleshooting, why figures can differ from the
PACS, administration, when to call CHT) is being written: its index and the handover plan are in
`docs/LAUMC_NEXT_SESSION.md`, section "Support handover to Intermedic".

## Scripts

| Script | Who | What |
|--------|-----|------|
| `update.sh` | support | update / roll back (backs up first when the update changes the database) |
| `scripts/backup.sh`, `scripts/restore.sh` | support | backups of every database and the configuration |
| `scripts/healthcheck.sh`, `scripts/support_bundle.sh` | support | health check, bundle for CHT |
| `scripts/regenerate_cert.sh` | support | renew the HTTPS certificate |
| `scripts/hl7_firewall.sh` | support, with IT | which hosts may send HL7 to port 6661 |
| `license_update.sh` | support, with CHT | apply a new licence |
| `install.sh` | CHT | a fresh installation only — never on a running server |
| `scripts/sjh_move.sh` | — | retired: SJH's one-time move (done 21 Nov 2026) |
| `scripts/sql/*.sql` | CHT | checks against the PACS / RIS, run by CHT only |
| `dev-setup.sh`, `scripts/setup_dev_wsl2.sh`, `scripts/local_stack.md`, `scripts/postgres_mcp.sh`, `scripts/sample_data/` | developers | laptop stack, never on the server |

## Developers

`CLAUDE.md` (architecture, conventions, rules), `docs/LAUMC_NEXT_SESSION.md` (open work), tests:
`python -m pytest tests` (see `scripts/local_stack.md`). Database changes only through
`migrations/NNNN_*.sql`.
