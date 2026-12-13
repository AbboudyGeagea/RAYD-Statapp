-- 0191_oru_vocabulary_v5_critical.sql — the ORU diagnosis vocabulary, v5, and a "critical" tick
-- per label (2026-12-13).
--
-- Measured on LAUMC's 352,976 ORU reports (10 Dec 2026, label co-occurrence + counts of the wording
-- around each label, aggregates only):
--   * "Dissection": 291 of 585 labels came only from surgical wording ("neck / lymph node /
--     axillary dissection"), never from an artery. "aortic dissection" already has its own label.
--   * "Tumor / Mass" in reports with a midline shift: 422 of 574 came only from "mass effect".
--   * "Emphysema" next to a pneumothorax: "subcutaneous emphysema", not the lung disease.
-- medspaCy keeps the longest phrase that matches, so a longer phrase below takes the words away
-- from the shorter label: "neck dissection" is no longer a Dissection. The NLP worker re-reads
-- every report with these (medspacy-v5, nlp_worker/worker.py run_upgrade).
--
-- is_critical: until now every label that is not benign made a report "critical" (34.7 % of
-- LAUMC's reports; critical results in the ACR sense are a few per cent). The radiologists now
-- untick the labels that are not critical results, on the ORU page (Manage Keywords, settings
-- capability). Every label starts ticked, so nothing changes until they do. A label is critical
-- when all its phrases are ticked; the page ticks or unticks all of a label's phrases at once.
-- The NLP worker brings hl7_oru_analysis.is_critical in line within a minute of a change.
--
-- Existing phrases are left as they are (ON CONFLICT DO NOTHING): an administrator may have
-- edited them. Runs on every site database (rule 10).

ALTER TABLE oru_diagnosis_vocabulary
    ADD COLUMN IF NOT EXISTS is_critical BOOLEAN NOT NULL DEFAULT TRUE;

INSERT INTO oru_diagnosis_vocabulary (phrase, canonical_label, is_benign) VALUES
  -- its own finding (brain imaging), no longer a tumour
  ('mass effect',               'Mass Effect',            FALSE),
  -- air under the skin (chest drains, surgery), no longer lung emphysema
  ('subcutaneous emphysema',    'Subcutaneous Emphysema', FALSE),
  ('surgical emphysema',        'Subcutaneous Emphysema', FALSE),
  -- surgery the patient had, not a finding
  ('neck dissection',           'Surgical Dissection',    TRUE),
  ('lymph node dissection',     'Surgical Dissection',    TRUE),
  ('node dissection',           'Surgical Dissection',    TRUE),
  ('nodal dissection',          'Surgical Dissection',    TRUE),
  ('axillary dissection',       'Surgical Dissection',    TRUE),
  ('pelvic dissection',         'Surgical Dissection',    TRUE),
  ('retroperitoneal dissection','Surgical Dissection',    TRUE),
  ('radical dissection',        'Surgical Dissection',    TRUE),
  ('surgical dissection',       'Surgical Dissection',    TRUE),
  -- a measurement, not a mass
  ('body mass',                 'Body Measurement',       TRUE),
  ('muscle mass',               'Body Measurement',       TRUE),
  ('bone mass',                 'Body Measurement',       TRUE),
  ('fat mass',                  'Body Measurement',       TRUE),
  ('lean mass',                 'Body Measurement',       TRUE),
  -- was only a built-in keyword of the critical findings log, which now goes by the labels
  ('rupture',                   'Rupture',                FALSE),
  ('ruptured',                  'Rupture',                FALSE)
ON CONFLICT (phrase) DO NOTHING;

-- Who changed the vocabulary, and which labels were unticked (migration 0186).
DROP TRIGGER IF EXISTS rayd_config_change ON public.oru_diagnosis_vocabulary;
CREATE TRIGGER rayd_config_change AFTER INSERT OR UPDATE OR DELETE ON public.oru_diagnosis_vocabulary
    FOR EACH ROW EXECUTE FUNCTION public.rayd_config_change();
