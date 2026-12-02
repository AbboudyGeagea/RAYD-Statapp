# RAYD at LAUMC — Support Guide

For Intermedic's support staff, who look after RAYD at LAUMC (Rizk Hospital and Saint Joseph
Hospital) from day to day. It says how RAYD runs, how to check it, what to do when something goes
wrong, and when to call Cure Health Tech (CHT).

> **Status: index only.** Each section below says what it will hold. Sections are written in the
> order of the support plan (S = safety, V = visibility, D = documents).

---

## Part 1 — Getting started

1. **What RAYD is**
   What the application does for the radiology department, who uses it (radiologists, managers,
   administrators), and which hospital systems it reads from (PACS, RIS, HIS, HL7 reports).
2. **The server at a glance**
   The one server, its four containers (`rayd_proxy`, `rayd_service`, `rayd_nlp`, `rayd_db`),
   the two databases (Rizk, Saint Joseph), the web address, the HL7 port. One diagram.
3. **Where the data comes from and when**
   The nightly import from PACS and RIS (05:00), the forecasts (06:30), HL7 messages all day,
   the NLP worker every minute, scheduled emails. A timeline of a normal day.
4. **Your access**
   Your account and role, the server login, where the passwords are kept (see Part 7), who to ask
   for more access.

## Part 2 — Daily and weekly routine

5. **Daily check (5 minutes)**
   The System status page: all green? Last night's import finished? HL7 arriving? Disk space?
   Last night's backup present? What to do with each red light.
6. **Weekly check**
   Backup copied off the server, certificate days left, disk trend, user requests waiting,
   alert emails of the week.
7. **Monthly tasks**
   Restore test, the JCI monthly workbook sent (2nd of the month), users who left disabled,
   licence expiry date.

## Part 3 — Running the server

8. **Start, stop, restart**
   The commands, in which order, and what users see meanwhile.
9. **Updating RAYD**
   `update.sh`: when CHT asks for an update, how to run it, what it prints, how to check the
   version afterwards (footer of every page).
10. **Rolling back an update**
    `update.sh --rollback`: when to use it, what it restores (code, and the database when the
    update changed it), how long it takes.
11. **Backups**
    What is backed up every night, where it is kept, for how long, the copy off the server, how to
    check a backup is good.
12. **Restoring from a backup**
    Step by step, on the test copy first, then on the server. Who must agree before a restore on
    the server.
13. **Logs**
    Where they are (`/opt/rayd/logs/<area>/`), which file for which problem, how long they are
    kept, how to read the last lines of each container.
14. **The support bundle**
    `support_bundle.sh`: what it collects (no patient data), when CHT asks for it, how to send it.
15. **Certificate and HTTPS**
    When the certificate expires, how to renew it, what users see when it has expired.
16. **Disk space**
    What grows (database, logs, backups), what may be cleaned and what never.

## Part 4 — When something goes wrong (troubleshooting)

Each entry: what the user sees → what to check → what to do → when to call CHT.

17. **A report shows nothing for yesterday** — the nightly import.
18. **The nightly import failed or is slow** — the ETL Control Room, the PACS connection, re-running it.
19. **Radiology reports (HL7) stopped arriving** — the listener, Mirth on the PACS server, the firewall.
20. **HIS orders stopped arriving** — same path, other message type.
21. **The word cloud / critical findings are not updated** — the NLP worker.
22. **A user cannot log in** — account pending or disabled, password reset, no hospital granted.
23. **A user sees the wrong hospital or no report** — sites, page and report access.
24. **Scheduled emails are not sent** — the Email Server page, Microsoft 365 sign-in, allowed domains.
25. **The site is slow** — the Resource Monitor, slow reports, database size.
26. **The site does not open at all** — containers, proxy, certificate, disk full.
27. **The live department board is empty** — BRAYN switched off, no messages from the RIS.
28. **A new machine (device) does not appear in reports** — Mapping.
29. **After an update something is broken** — rollback, then CHT.

## Part 5 — Why RAYD's numbers can differ from PACS or RIS

For answering users' questions. Plain words, one example each.

30. **Structured reports (SR) are not counted.**
31. **Each study belongs to one hospital** — how RAYD decides, and why the PACS site label alone is wrong
    (double-read mammography).
32. **Machines behind a gateway** are counted under the real machine.
33. **The HIS sends every order twice** — the copy left "Scheduled" is not counted.
34. **Test patients and placeholder referrers** are left out.
35. **Staff who left** show as "Former staff"; their exams still count.
36. **Cardiology devices** are not imported.
37. **Times come from the station's clock** (PACS audit trail) — small differences in turnaround.
38. **Data is one day late** — reports read last night's import, except the live board.
39. **Modality comes from the device mapping**, not from the study.
40. **How to check a figure against PACS** — the comparison scripts CHT provides, who may run them.

## Part 6 — Administration in RAYD

41. **Roles** — Super user, CHT, Administrator, User: who may do what.
42. **Users** — creating, approving, disabling; granting hospitals, pages and reports.
43. **Devices and mapping** — adding a machine, its modality, room and opening hours.
44. **Settings** — shifts, after-hours, turnaround bands, ER targets, utilization limits.
45. **Email Server** — the mail server, Microsoft 365, allowed domains, testing.
46. **Scheduled emails** — Report Composer and Super Report schedules, who receives what.
47. **Licence** — reading the expiry date, applying a new licence (`license_update.sh`).
48. **BRAYN console** — what the on/off switch does, the "To fix" list. Change only with CHT.
49. **Holiday calendar** — keeping Report AI's calendar up to date each year.
50. **Who changed what** — the audit log.

## Part 7 — Boundaries, escalation and records

51. **What support does, what CHT does**
    A table: restart, update, restore, users, mapping, settings → support; code, database changes,
    PACS/RIS queries, hospital routing, BRAYN rules → CHT.
52. **Never do**
    Edit the database by hand, run SQL on PACS, delete rows, change `.env` without CHT, share
    patient data outside the hospital.
53. **How to call CHT**
    Contacts, hours, what to send (support bundle, screenshot, time, user), expected response times
    by severity.
54. **Severity levels**
    1 site down / data lost, 2 import or HL7 stopped, 3 one report wrong, 4 question or request.
55. **Secrets register**
    Where each secret is kept and who holds it (never the values): `SECRET_KEY`, `.env`, PACS/RIS
    account, Microsoft 365 app, certificate, licence, server logins.
56. **Change record**
    Each update, restore, setting change: date, who, why.

## Appendices

- A. Command sheet (one page)
- B. Server paths
- C. Scheduled jobs and their times
- D. Containers, ports and firewall openings
- E. Glossary (PACS, RIS, HIS, HL7, ORU, ORM, AE title, TAT, wet read, ETL…)
