"""
tests/test_nlp_v6_medspacy.py
────────────────────────────────────────────────────────────────
medspacy-v6 (13 Dec 2026), on the real medspaCy pipeline of the NLP worker: which ruptures
leave Rupture (_PATTERN_RULES), and the sentence that starts with a digit
(_digit_sentence_start). Needs medspaCy, which only the rayd_nlp image has: skipped elsewhere.
Run it there with
    docker cp tests/test_nlp_v6_medspacy.py rayd_nlp:/tmp/ && docker cp nlp_worker/worker.py rayd_nlp:/tmp/
    docker exec -w /tmp rayd_nlp python test_nlp_v6_medspacy.py
"""
import os
import sys

try:
    import pytest
    pytest.importorskip('medspacy')
except ImportError:                     # the rayd_nlp image has no pytest: run as a script
    pytest = None

HERE = os.path.dirname(os.path.abspath(__file__))
for d in (HERE, os.path.join(os.path.dirname(HERE), 'nlp_worker')):
    if os.path.exists(os.path.join(d, 'worker.py')):
        sys.path.insert(0, d)
        break
import worker  # noqa: E402

VOCAB = [('rupture', 'Rupture'), ('ruptured', 'Rupture'), ('aneurysm', 'Aneurysm'),
         ('fracture', 'Fracture'), ('pleural effusion', 'Pleural Effusion'), ('effusion', 'Effusion'),
         ('mass', 'Tumor / Mass'), ('mass effect', 'Mass Effect'),
         ('tendon rupture', 'Tendon / Ligament Rupture'), ('ruptured baker\'s cyst', 'Cyst Rupture'),
         ('implant rupture', 'Implant Rupture'), ('rupture of membranes', 'Rupture of Membranes'),
         ('ruptured ovarian cyst', 'Gynaecological / Renal Rupture')]


def labels_of(text):
    worker.DIAGNOSES = VOCAB
    worker._BENIGN_LABELS = set()
    if worker._NLP is None:
        assert worker._load_medspacy() is not None
    return set(worker._labels(worker._affirmed_phrases_batch([text], strict=True)[0]))


CASES = [
    ("Complete rupture of the anterior cruciate ligament.", {'Tendon / Ligament Rupture'}),
    ("Complete rupture of the ACL graft fibers.", {'Tendon / Ligament Rupture'}),
    ("Rupture of the right supraspinatus tendon.", {'Tendon / Ligament Rupture'}),
    ("Partial rupture of the long head of the biceps tendon.", {'Tendon / Ligament Rupture'}),
    ("Achilles tendon rupture.", {'Tendon / Ligament Rupture'}),
    ("Ruptured anterior cruciate ligament.", {'Tendon / Ligament Rupture'}),
    ("No rupture of the ACL.", set()),
    ("Ruptured right popliteal (Baker's) cyst.", {'Cyst Rupture'}),
    ("Ruptured Baker's cyst.", {'Cyst Rupture'}),
    ("Intracapsular rupture of the left breast implant.", {'Implant Rupture'}),
    ("Premature rupture of the membranes.", {'Rupture of Membranes'}),
    ("Ruptured hemorrhagic cyst of the right ovary.", {'Gynaecological / Renal Rupture'}),
    ("Left forniceal rupture with perinephric fluid.", {'Gynaecological / Renal Rupture'}),
    # vessels stay Rupture
    ("Ruptured anterior communicating artery aneurysm.", {'Rupture', 'Aneurysm'}),
    ("Rupture of the papillary muscle.", {'Rupture'}),
    ("Ruptured popliteal artery aneurysm.", {'Rupture', 'Aneurysm'}),
    # a sentence that starts with a digit
    ("No fracture. 3 mm effusion.", {'Effusion'}),
    ("No mass effect. 2 cm mass in the liver.", {'Tumor / Mass'}),
    ("No fracture seen on fig. 3 effusion", set()),
]


def check(text, expected):
    got = labels_of(text)
    assert got == expected, f"{text!r}: {got} != {expected}"


if pytest is not None:
    @pytest.mark.parametrize('text,expected', CASES)
    def test_v6_labels(text, expected):
        check(text, expected)


if __name__ == '__main__':
    failed = 0
    for text, expected in CASES:
        try:
            check(text, expected)
            print('ok  ', text)
        except AssertionError as e:
            failed += 1
            print('FAIL', e)
    sys.exit(1 if failed else 0)
