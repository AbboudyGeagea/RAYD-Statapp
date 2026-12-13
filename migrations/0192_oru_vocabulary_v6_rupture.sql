-- 0192_oru_vocabulary_v6_rupture.sql — the ORU diagnosis vocabulary, v6: ruptures that are not
-- emergencies (2026-12-13).
--
-- Measured on LAUMC after v5 (353,706 reports, aggregates only): 2,025 reports were labelled
-- Rupture, about 4 % of them a vessel (ruptured aneurysm, AComm, bladder). The rest: "complete
-- rupture of the anterior cruciate ligament" and other ligaments and tendons (MR 1,049 of the
-- 2,025, US 302), ruptured Baker's / popliteal cysts (~276), breast implants, the membranes in
-- pregnancy; and ovarian / corpus luteum cysts and forniceal ruptures, which the radiologists judge.
-- Each gets a label of its own. The anatomy comes after "rupture of the", so most of the wording
-- is matched by token patterns in the NLP worker (nlp_worker/worker.py _PATTERN_RULES): each
-- label needs at least one active phrase here, which its patterns count as. Deactivating every
-- phrase of a label turns its patterns off too.
--
-- is_critical (migration 0191): the musculoskeletal, cyst, implant and membrane labels start
-- unticked, so they no longer make a report critical; "Gynaecological / Renal Rupture" starts
-- ticked, for the radiologists to decide. Rupture itself (vessels and everything not listed)
-- stays as it is.
--
-- Also: "nodes dissection" (plural) was still read as an arterial Dissection (~10 reports).
--
-- The NLP worker re-reads every report with these (medspacy-v6, run_upgrade). Existing phrases
-- are left as they are (ON CONFLICT DO NOTHING). Runs on every site database (rule 10).

INSERT INTO oru_diagnosis_vocabulary (phrase, canonical_label, is_benign, is_critical) VALUES
  ('tendon rupture',              'Tendon / Ligament Rupture',      FALSE, FALSE),
  ('ligament rupture',            'Tendon / Ligament Rupture',      FALSE, FALSE),
  ('acl rupture',                 'Tendon / Ligament Rupture',      FALSE, FALSE),
  ('cuff rupture',                'Tendon / Ligament Rupture',      FALSE, FALSE),
  ('muscle rupture',              'Tendon / Ligament Rupture',      FALSE, FALSE),
  ('ruptured baker''s cyst',      'Cyst Rupture',                   FALSE, FALSE),
  ('ruptured popliteal cyst',     'Cyst Rupture',                   FALSE, FALSE),
  ('ruptured ganglion',           'Cyst Rupture',                   FALSE, FALSE),
  ('implant rupture',             'Implant Rupture',                FALSE, FALSE),
  ('intracapsular rupture',       'Implant Rupture',                FALSE, FALSE),
  ('extracapsular rupture',       'Implant Rupture',                FALSE, FALSE),
  ('ruptured implant',            'Implant Rupture',                FALSE, FALSE),
  ('rupture of membranes',        'Rupture of Membranes',           FALSE, FALSE),
  ('premature rupture of membranes', 'Rupture of Membranes',        FALSE, FALSE),
  ('ruptured ovarian cyst',       'Gynaecological / Renal Rupture', FALSE, TRUE),
  ('ruptured corpus luteum',      'Gynaecological / Renal Rupture', FALSE, TRUE),
  ('forniceal rupture',           'Gynaecological / Renal Rupture', FALSE, TRUE),
  ('nodes dissection',            'Surgical Dissection',            TRUE,  TRUE),
  ('lymph nodes dissection',      'Surgical Dissection',            TRUE,  TRUE)
ON CONFLICT (phrase) DO NOTHING;
