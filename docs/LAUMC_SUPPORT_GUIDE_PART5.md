# RAYD support guide — Part 5: Why RAYD's numbers can differ from PACS or RIS

For Intermedic's support staff, to answer a user who says "RAYD shows X, but PACS (or the RIS)
shows Y". Each entry says what the user sees, why, an example, and what to answer. Most
differences are on purpose: RAYD counts the way the department agreed, and the PACS or RIS
screen counts another way.

**First questions to ask the user, every time:**
1. Which report, which period, which filters? Send the page's address: it holds them all.
2. What did you compare it with? A PACS list, a RIS worklist query, an Excel file? Which period
   and filters did that one use?
3. Which hospital was picked in RAYD's header? Rizk and Saint Joseph are two separate databases.

Half of all "wrong numbers" end at question 2: the two lists did not cover the same period, the
same patients or the same machines.

---

## 30. Structured reports (SR) are not counted

**What the user sees:** PACS lists more studies than RAYD for the same machine and day.
**Why:** a CT or a mammography often has a second "study" next to it, a structured report (the
dose report, modality SR). The machine creates it automatically; nobody performed or reads it.
RAYD leaves every SR out, everywhere.
**Example:** a PACS search on a CT room that does not filter SR can list up to twice as many
lines as the scans done, one dose report next to each scan.
**Answer:** filter the PACS list on the real modality (CT, MR...) or remove SR, then compare.

## 31. Each study belongs to one hospital

**What the user sees:** a Rizk study missing from Rizk's figures, or a count per hospital that
does not match the PACS "site" column.
**Why:** RAYD decides the hospital from the machine that made the study and from the order, not
from the PACS site label alone. The label is wrong in one known case: when Rizk mammography is
double-read, PACS stamps the Rizk study with Saint Joseph's site number. RAYD counts it under
Rizk.
**Answer:** check which machine made the study (Mapping lists each machine and its hospital). If
the machine's hospital is wrong in Mapping, correct it there (CHT or an administrator); RAYD
follows after the next night.

## 32. Machines behind a gateway are counted under the real machine

**What the user sees:** PACS shows studies from a gateway (Saint Joseph's SJHCSAPWFMFIR, Rizk's
LAUMCWFM2FIR); RAYD shows them under a CT or MR room instead.
**Why:** some machines send their images through a gateway, and PACS records the gateway as the
sender. The gateway keeps the name of the machine behind it, and RAYD counts the study under that
real machine, so room and device reports are right.
**Answer:** compare per real machine, not per gateway. A list "per sending AE" in PACS will not
match RAYD's rooms for these studies, and should not.

## 33. The HIS sends every order twice

**What the user sees:** the RIS (or an HIS export) shows more orders than RAYD, mostly in
"Scheduled".
**Why:** the HIS sends each order to the RIS twice. One copy goes on (arrived, exam done); the
other stays "Scheduled" forever. Once the order's day has passed, RAYD leaves the copy still
"Scheduled" out, with its events.
**Example:** a raw RIS export of last week's HIS orders comes close to twice the real number,
the extra half still "Scheduled" days after their date.
**Answer:** in the RIS, compare without the orders still "Scheduled" after their date.

## 34. Test patients and placeholder referrers are left out

**What the user sees:** a few exams in the RIS or PACS that RAYD never shows, or a referring
doctor blank in RAYD.
**Why:** CHT keeps a list (BRAYN console > Placeholders) of test patients, which are not
counted, and of placeholder referrers such as "Referring, Generic". For a placeholder referrer
the exam still counts, but the referrer reads blank, so the "per referrer" reports are not
inflated by a fake name. Service accounts on the RIS staff list are left out the same way.
**Answer:** if a real patient or doctor is on that list by mistake, call CHT.

## 35. Staff who left show as "Former staff"

**What the user sees:** "Former staff" instead of a radiologist's or technologist's name.
**Why:** when the switch in Report 39 (Staff status) is on, everyone inactive on the RIS and/or
PACS reads "Former staff" in every report. Their exams still count; only the name is hidden.
**Answer:** if someone still working shows as "Former staff", their account is inactive on the
RIS or PACS: the hospital's RIS/PACS administrator reactivates it, and RAYD follows the next
night.

## 36. Cardiology devices are not imported

**What the user sees:** cath lab and echo studies (EPIQCVX, AZURION) are in PACS but nowhere in
RAYD.
**Why:** cardiology is not radiology; the department asked to leave it out (17 Nov 2026). Rizk's
hybrid operating room (AZURION7FLEXARM) is radiology and stays.
**Answer:** this is on purpose.

## 37. Times come from the reading station's clock

**What the user sees:** a turnaround a few minutes different from what the radiologist remembers,
or a "first open" a few minutes before the images "arrived".
**Why:** opens, locks and signatures come from the PACS audit trail, which writes the time of the
workstation where it happened. Notes and image arrival use the PACS server's clock. Two clocks a
few minutes apart give small differences. Images also start arriving before the study is
complete, so a first open before "images arrived" is normal.
**Answer:** differences of a few minutes are expected. Hours are not: then call CHT.

## 38. Data is one day late

**What the user sees:** today's exams are missing, or something corrected in PACS this morning
still shows the old way.
**Why:** RAYD imports PACS and RIS once a night (from 05:00). Reports show everything up to last
night. Only the live department board and the HL7 pages (reports and orders as they arrive) are
live. A change made in PACS to a study more than 10 days old is not picked up by the nightly
import.
**Answer:** check again tomorrow. If yesterday is missing too, the import failed: see entry 18.
For a correction on an old study, call CHT.

## 39. Modality comes from the device mapping

**What the user sees:** PACS says the study is "OT" or "PR"; RAYD counts it as CT or MR.
**Why:** machines do not always write the right modality in the study. RAYD takes the modality of
the machine from Mapping (each device has one), and uses the study's own value only for a
machine not in Mapping.
**Answer:** if a machine counts under the wrong modality, its modality in Mapping is wrong:
correct it there (see entry 43).

## 39a. One exam on the RIS can be several procedures, but one study in PACS

**What the user sees:** the RIS counts more exams than RAYD counts studies, often by a third on
CT. Typically: a radiologist's RIS list shows 575 reports, RAYD's Report 36 shows 423 studies.
**Why:** a CT of abdomen and pelvis is ordered as two procedures on the RIS, scanned once, stored
as one study in PACS and reported in one report. The RIS counts two, PACS counts one. Measured on
the main CT (CTHD), April to July 2026: 2,243 RIS procedures, 1,499 PACS studies; 680 of the 744
procedures without a study of their own shared the report of the one that had it. Pelvis with
injection alone: 375 of 389 had no study of their own.
**Where RAYD shows both:**
- Report 36, Radiologists tab: "Measured / studies" and, next to it, "RIS procedures". The RIS
  procedures column is the one that ties out with a RIS list of reports per radiologist.
- Report 22: the volume table counts studies; tick "Count linked exams separately (match RIS)"
  to count RIS exams.
- Report Composer: the "Exams" start tile counts RIS procedures; "Studies (PACS)" counts studies.
**Answer:** ask which one the user wants: scans (studies) or procedures (what the RIS bills and
lists). Turnaround times are always measured per study, once per scan.

## 39b. Each report counts by its own date

**What the user sees:** the same month, two different totals in two places.
**Why:** an exam has several dates, and a period "October" picks different exams depending on
which one is used:
- **Study date** (PACS, when the images were taken): Report 22 and most PACS-based reports.
- **Appointment date** (RIS, when the patient was booked for): the Report Composer's Exams tile.
- **Performed date** (RIS, when the step started): a RIS worklist query filtered on the step's
  start, like the one used to compare Report 36.
- **Signature date** (when the report was approved): some turnaround views.
An exam booked for 31 October, performed on 1 November at 00:20 and approved on 2 November falls
in October for one, November for the others.
**Answer:** check which date the other list used, and pick the same one in RAYD where the report
offers it (the Report Composer lets you choose the date in the sentence).

## 39c. Some reports leave a group out on purpose

**What the user sees:** a report shows fewer exams than another for the same period and machine.
**Why:** a few reports measure one group only, as the department asked:
- **Report 36 (Radiologist TAT)** leaves out ER studies (since 7 Dec 2026). They are in
  Report 38, the ER dashboard, which has its own turnaround by radiologist. A line on Report 36
  links there.
- **Report 36's Radiologists tab** counts only studies that reached PACS since the PACS audit copy
  began (1 January 2026). Older studies have no record of who opened and signed them.
- **Report 37 (JCI urgent emergent)** counts ER plus the departments an administrator ticked as
  urgent.
- **The left filter panel**: a filter ticked "Exclude" removes what it lists. Look at the filter
  panel before comparing.
**Answer:** check the report's description (the (i) next to its title) and its filters.

## 40. How to check a figure against PACS or the RIS

When the questions above do not explain a difference, the figure has to be checked against the
source. CHT provides read-only comparison scripts for this; none of them changes anything.

| Script (in `scripts/sql/` on the server) | Checks | Runs where | Who may run it |
|---|---|---|---|
| `report36_vs_ris_signed.sql` | Reports signed per radiologist, RIS way vs Report 36 way, and where they part | RAYD's database, one command on the server | Support, when CHT asks or a user disputes Report 36 |
| `report22_ct_october_check.sql` | Report 22's counts against PACS and RIS (written for CT, October 2026; change the dates) | Part A on RAYD; B and C in SQL Developer on PACS / RIS | Someone with PACS / RIS database access, with CHT |
| `critical_results_simple_oracle.sql` | Critical results: first open, critical notes, 30-minute compliance | SQL Developer or DBeaver on PACS | Someone with PACS database access |
| `report_32_signature_spotcheck.sql`, `report_37_first_open_spotcheck.sql` | Six studies' signature / first open in RAYD against the PACS audit trail | PACS, after a command on the server picks the six | With CHT |
| `sjh_census.sql` | How many Saint Joseph rows are still in Rizk's database | RAYD's database | Support |

A command on RAYD's database looks like this (from `/opt/rayd`):

```
sudo docker exec -i rayd_db psql -U etl_user -d etl_db < scripts/sql/report36_vs_ris_signed.sql
```

Saint Joseph's database is `etl_db_sjh`: use `-d etl_db_sjh` for its figures.

**Rules:**
- Never run anything on PACS or RIS that is not one of these read-only scripts, and never during
  the day for a whole year at once: run a month first.
- Never copy a script's output with patient names, MRNs or accession numbers into email or chat
  outside the hospital. Send CHT the totals, not the patient rows.
- If a script shows RAYD wrong (not just counting another way), stop and call CHT with the
  output: that is a fault, not a question of definitions.

**A real case (7 Dec 2026):** the RIS showed 154 November CT procedures "not approved" that PACS
showed signed. That was a fault: RAYD copied each RIS step once, before its report existed, and
never read it again. CHT fixed the nightly import to re-read the last 30 days. This is what
entry 40 is for.
