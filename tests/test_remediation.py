"""Verify-and-rollback and crash recovery, with a fake Kubernetes layer."""
import time
from types import SimpleNamespace as NS

from selfheal.audit import AuditStore
from selfheal.decision import Decision
from selfheal.detector import OOM, Failure
from selfheal.k8s import ANNOT_ID
from selfheal.quantity import MI
from selfheal.remediation import Remediator


class FakeKube:
    def __init__(self, outcome="healthy"):
        self.limit = "128Mi"
        self.annotation = None
        self.patches = []
        self.outcome = outcome

    def patch_memory(self, ns, name, container, limit, request, rid, dry_run=False):
        self.patches.append((limit, request, dry_run))
        if not dry_run:
            self.limit, self.annotation = limit, rid

    def deployment(self, ns, name):
        return NS(metadata=NS(annotations={ANNOT_ID: self.annotation} if self.annotation else {}))

    def container_memory_raw(self, dep, container):
        return self.limit, self.limit

    def fix_outcome(self, ns, name, container, target):
        return self.outcome, "test"


def run(outcome):
    kube, store, escalations = FakeKube(outcome), AuditStore(":memory:"), []
    r = Remediator(kube, store, lambda rec, why: escalations.append(why))
    d = Decision("auto-fix", 0.8, ["ok"], 160 * MI, 160 * MI)
    rid = r.apply("demo", "oom", Failure(OOM, "hog", 5, 137), {"verifyAfterMinutes": 1}, d,
                  {"limit": "128Mi", "request": "128Mi"})
    store.update(rid, verify_at=time.time() - 1)  # pretend the verify window has passed
    r.check_due()
    return kube, store.get(rid), escalations


def test_dry_run_happens_before_the_real_patch():
    kube, _, _ = run("healthy")
    assert kube.patches[0] == ("160Mi", "160Mi", True)
    assert kube.patches[1] == ("160Mi", "160Mi", False)


def test_healthy_fix_succeeds():
    kube, rec, esc = run("healthy")
    assert rec["state"] == "SUCCEEDED" and kube.limit == "160Mi" and esc == []


def test_failed_fix_is_rolled_back_and_escalated():
    kube, rec, esc = run("unhealthy")
    assert rec["state"] == "ROLLED_BACK" and kube.limit == "128Mi" and len(esc) == 1


def test_someone_elses_change_is_never_rolled_back():
    kube, rec, esc = run("superseded")
    assert rec["state"] == "FAILED" and kube.limit == "160Mi" and len(esc) == 1


def test_crash_before_patch_is_abandoned_safely():
    kube, store = FakeKube(), AuditStore(":memory:")
    rid = store.create(namespace="demo", workload="oom", container="hog", failure=OOM, action="auto-fix",
                       state="PLANNED", original={"limit": "128Mi", "request": "128Mi"},
                       target={"limit": "160Mi", "request": "160Mi"}, verify_at=time.time() + 60)
    Remediator(kube, store, lambda *a: None).check_due()
    assert store.get(rid)["state"] == "FAILED" and kube.patches == []


def test_crash_after_patch_resumes_verification():
    kube, store = FakeKube(), AuditStore(":memory:")
    rid = store.create(namespace="demo", workload="oom", container="hog", failure=OOM, action="auto-fix",
                       state="PLANNED", original={"limit": "128Mi", "request": "128Mi"},
                       target={"limit": "160Mi", "request": "160Mi"}, verify_at=time.time() + 60)
    kube.limit, kube.annotation = "160Mi", rid  # the patch landed, then the operator died
    Remediator(kube, store, lambda *a: None).check_due()
    assert store.get(rid)["state"] == "APPLIED"
