import pytest

from sentinel.diagnosis import (Detector, Sample, choose_actions, naive_rank, rank,
                                replicas_needed)
from sentinel.topology import DEPS


def healthy():
    return {s: Sample(rps=20, work_ms=31, queue_ms=0.1, total_ms=60) for s in DEPS}


def trained():
    d = Detector()
    for _ in range(10):
        assert d.update(healthy()) == {}
    return d


def test_one_bad_sample_is_not_an_incident():
    d = trained()
    bad = healthy()
    bad["ledger"].work_ms = 330
    assert d.update(bad) == {}
    assert "slow" in d.update(bad)["ledger"]


@pytest.mark.parametrize("blip", [[60, 60, 60], [200, 100, 60], [100, 31, 100, 31, 100]])
def test_brief_slowness_on_a_busy_host_is_ignored(blip):
    d = trained()
    for ms in blip:
        x = healthy()
        x["gateway"].work_ms = ms
        assert d.update(x) == {}


def test_mild_slowness_that_lasts_is_reported():
    d = trained()
    x = healthy()
    x["ledger"].work_ms = 70
    results = [d.update(x) for _ in range(5)]
    assert results[:4] == [{}] * 4
    assert "slow" in results[4]["ledger"]


def test_rejected_requests_are_urgent():
    d = trained()
    x = healthy()
    x["ledger"].shed = 0.3
    d.update(x)
    assert "queue" in d.update(x)["ledger"]


def test_anomalies_do_not_become_the_new_normal():
    d = trained()
    bad = healthy()
    bad["ledger"].work_ms = 330
    for _ in range(100):
        out = d.update(bad)
    assert "slow" in out["ledger"]


def test_dependency_errors_are_not_blamed_on_the_caller():
    d = trained()
    bad = healthy()
    bad["gateway"].dep_error = bad["orders"].dep_error = 1.0
    bad["payments"].up = 0
    d.update(bad)
    assert list(d.update(bad)) == ["payments"]


def test_queues_upstream_are_explained_by_slow_dependency():
    anomalies = {"gateway": {"queue": 50}, "orders": {"queue": 50}, "ledger": {"slow": 20}}
    assert rank(anomalies)[0][0] == "ledger"


def test_naive_method_blames_the_symptom():
    bad = healthy()
    bad["gateway"].dep_error = 1.0
    bad["ledger"].own_error = 0.6
    assert naive_rank(bad) == "gateway"


@pytest.mark.parametrize("signals,releases,expected", [
    ({"errors": 60}, [("v1", None, 0), ("v2", None, 990)], "rollback"),
    ({"errors": 60}, [("v1", None, 0), ("v2", None, 100)], "restart"),
    ({"down": 100}, [("v1", None, 0)], "restart"),
    ({"queue": 40}, [("v1", None, 0)], "scale"),
    ({"queue": 40, "slow": 30}, [("v1", None, 0)], "restart"),
])
def test_first_repair(signals, releases, expected):
    assert choose_actions("ledger", signals, Sample(), releases, 1000)[0][0] == expected


def test_scaling_is_bounded():
    assert replicas_needed("ledger", Sample(rps=140, work_ms=31)) == 3
    assert replicas_needed("ledger", Sample(rps=9999, work_ms=31)) == 4
