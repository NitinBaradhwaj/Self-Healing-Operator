import time

from selfheal.audit import AuditStore


def make(store, **kw):
    base = dict(namespace="demo", workload="oom", container="hog", failure="OOMKilled",
                action="auto-fix", state="PLANNED", confidence=0.8, reasons=["r"],
                original={"limit": "128Mi", "request": "128Mi"},
                target={"limit": "160Mi", "request": "160Mi"}, verify_at=time.time())
    base.update(kw)
    return store.create(**base)


def test_write_ahead_record_round_trips():
    s = AuditStore(":memory:")
    rid = make(s)
    rec = s.get(rid)
    assert rec["state"] == "PLANNED" and rec["target"]["limit"] == "160Mi"
    assert s.active_for("demo", "oom")
    assert [r["id"] for r in s.unfinished()] == [rid]


def test_finished_records_are_not_active():
    s = AuditStore(":memory:")
    rid = make(s)
    s.update(rid, state="SUCCEEDED")
    assert not s.active_for("demo", "oom")
    assert s.has_success("demo", "oom")
    assert s.attempts_since("demo", "oom", 0) == 1


def test_abandoned_attempts_do_not_count():
    s = AuditStore(":memory:")
    rid = make(s)
    s.update(rid, state="FAILED")
    assert s.attempts_since("demo", "oom", 0) == 0


def test_recent_decision_dedups_escalations_only():
    s = AuditStore(":memory:")
    make(s, action="escalate", state="ESCALATED")
    assert s.recent_decision("demo", "oom", "hog", "OOMKilled", 60)
    assert not s.recent_decision("demo", "oom", "hog", "CrashLoopBackOff", 60)
