from prahari.ds import Mass, combine


def test_weak_signals_stay_uncertain():
    # three weak, independent indications do not add up to certainty
    c = combine([Mass(0.3), Mass(0.3), Mass(0.3)])
    assert 0.6 < c.belief < 0.7
    assert c.plausibility == 1.0 and c.conflict == 0.0


def test_strong_veto_overturns_positives_and_reports_conflict():
    c = combine([Mass(0.6), Mass(0.25), Mass(0.0, 0.9)])
    assert c.belief < 0.25
    assert c.plausibility < 0.3
    assert c.conflict > 0.4


def test_order_does_not_matter():
    ms = [Mass(0.5), Mass(0.0, 0.4), Mass(0.3), Mass(0.2, 0.1)]
    a, b = combine(ms), combine(list(reversed(ms)))
    assert abs(a.belief - b.belief) < 1e-3 and abs(a.plausibility - b.plausibility) < 1e-3


def test_total_conflict_falls_back_to_ignorance():
    c = combine([Mass(1.0), Mass(0.0, 1.0)])
    assert c.belief == 0.0 and c.plausibility == 1.0 and c.conflict == 1.0
