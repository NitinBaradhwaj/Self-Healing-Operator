"""Kopf wiring: watch pods, decide, act. Run with:

    kopf run -m selfheal.handlers --namespace demo --standalone
"""
import logging
import os
import threading
import time
from typing import Any

import kopf

from selfheal.audit import AuditStore
from selfheal.decision import Context, Decision, decide
from selfheal.detector import Failure, detect
from selfheal.escalation import escalate
from selfheal.k8s import Kube, load_config
from selfheal.quantity import to_bytes, to_mi
from selfheal.remediation import Remediator

log = logging.getLogger("selfheal")

DEFAULT_POLICY: dict[str, Any] = {"mode": "observe"}  # no policy = safest behaviour
DEDUP_SECONDS = 60 * 60        # log/escalate each incident at most once an hour
WAIT_RECHECK_SECONDS = 60      # during a cooldown, re-evaluate at most once a minute
PROTECTED = {"kube-system", os.environ.get("SELFHEAL_NAMESPACE", "selfheal-system")}
BREAKER_MIN_WORKLOADS = 10
BREAKER_RATIO = 0.2
FAILING_WINDOW_SECONDS = 600


@kopf.on.startup()
def startup(memo: kopf.Memo, **_: Any) -> None:
    logging.getLogger("kopf.objects").setLevel(logging.WARNING)  # hide "Handler succeeded" noise
    load_config()
    memo.kube = Kube()
    memo.store = AuditStore(os.environ.get("SELFHEAL_DB", "selfheal-audit.db"))
    memo.remediator = Remediator(memo.kube, memo.store, escalate)
    memo.lock = threading.Lock()
    memo.failing = {}   # (ns, workload) -> last time seen failing
    memo.waiting = {}   # incident key -> don't re-evaluate before this time
    memo.stop = threading.Event()

    memo.remediator.check_due()  # crash safety: resume unfinished work first

    def verifier() -> None:
        while not memo.stop.wait(15):
            try:
                memo.remediator.check_due()
            except Exception:
                log.exception("verifier loop error")

    threading.Thread(target=verifier, name="selfheal-verifier", daemon=True).start()
    log.info("selfheal operator started")


@kopf.on.cleanup()
def cleanup(memo: kopf.Memo, **_: Any) -> None:
    memo.stop.set()


@kopf.index("selfheal.dev", "v1alpha1", "remediationpolicies")
def policies(namespace: str, spec: Any, **_: Any) -> dict[str, dict[str, Any]]:
    """Live map of namespace -> policy spec."""
    return {namespace: dict(spec)}


def policy_for(namespace: str, index: kopf.Index) -> dict[str, Any]:
    found = list(index.get(namespace, []))
    if len(found) > 1:
        log.warning(f"{len(found)} RemediationPolicies in {namespace}; using the first one")
    return found[0] if found else DEFAULT_POLICY


def build_context(memo: kopf.Memo, dep: Any, f: Failure, kinds: set[str]) -> tuple[Context, dict[str, str | None]]:
    kube, store = memo.kube, memo.store
    ns, name, now = dep.metadata.namespace, dep.metadata.name, time.time()
    lim_raw, req_raw = kube.container_memory_raw(dep, f.container)
    last = store.last_action_ts(ns, name)

    failing = [k for k, t in memo.failing.items() if now - t < FAILING_WINDOW_SECONDS]
    total = sum(kube.deployment_count(n) for n in {k[0] for k in failing})
    breaker = total >= BREAKER_MIN_WORKLOADS and len(failing) / total > BREAKER_RATIO

    ctx = Context(
        current_limit=to_bytes(lim_raw) if lim_raw else None,
        current_request=to_bytes(req_raw) if req_raw else None,
        replicas=dep.spec.replicas or 1,
        gitops_managed=kube.gitops_managed(dep),
        hpa_scales_on_memory=kube.hpa_scales_on_memory(ns, name),
        vpa_active=kube.vpa_active(ns, name),
        opted_out=kube.opted_out(dep),
        protected_namespace=ns in PROTECTED,
        breaker_open=breaker,
        attempts_24h=store.attempts_since(ns, name, now - 86400),
        actions_last_hour_ns=store.actions_since_ns(ns, now - 3600),
        minutes_since_last_action=(now - last) / 60 if last else None,
        recent_image_change=kube.recent_image_change(dep, f.container),
        other_failure_kinds=len(kinds) - 1,
        previous_success=store.has_success(ns, name),
        node_allocatable=kube.smallest_node_memory(),
        limitrange_max=kube.limitrange_max(ns),
        quota_headroom=kube.quota_headroom(ns),
    )
    return ctx, {"limit": lim_raw, "request": req_raw}


@kopf.on.event("", "v1", "pods")
def on_pod(event: Any, body: Any, namespace: str, policies: kopf.Index, memo: kopf.Memo, **_: Any) -> None:
    if event.get("type") == "DELETED":
        return
    failures = detect(body)
    if not failures:
        return
    workload = memo.kube.owning_deployment(body)
    if workload is None:
        return  # bare pods and Jobs are out of scope for now

    memo.failing[(namespace, workload)] = time.time()
    policy = policy_for(namespace, policies)
    kinds = {f.kind for f in failures}

    with memo.lock:  # one decision at a time, so two replicas can't trigger two fixes
        if memo.store.active_for(namespace, workload):
            return  # a fix is already in progress for this workload
        for f in failures:
            key = (namespace, workload, f.container, f.kind)
            if memo.waiting.get(key, 0) > time.time():
                continue
            if memo.store.recent_decision(namespace, workload, f.container, f.kind, DEDUP_SECONDS):
                continue
            dep = memo.kube.deployment(namespace, workload)
            ctx, original = build_context(memo, dep, f, kinds)
            d = decide(f, policy, ctx)
            act(memo, namespace, workload, f, policy, ctx, d, original)
            if d.action == "auto-fix":
                return


def act(memo: kopf.Memo, ns: str, workload: str, f: Failure, policy: dict[str, Any],
        ctx: Context, d: Decision, original: dict[str, str | None]) -> None:
    key = (ns, workload, f.container, f.kind)
    if d.action == "wait":
        memo.waiting[key] = time.time() + WAIT_RECHECK_SECONDS
        log.info(f"WAIT {ns}/{workload} [{f.kind}]: {d.reasons[-1]}")
        return
    if d.action == "auto-fix":
        memo.remediator.apply(ns, workload, f, policy, d, original)
        return

    target = None
    if d.new_limit is not None:
        target = {"limit": to_mi(d.new_limit),
                  "request": to_mi(d.new_request) if d.new_request is not None else None}
    state = "OBSERVED" if d.action == "observe" else "ESCALATED"
    rid = memo.store.create(namespace=ns, workload=workload, container=f.container, failure=f.kind,
                            action=d.action, state=state, confidence=d.confidence, reasons=d.reasons,
                            original=original, target=target)
    if d.action == "escalate":
        escalate(memo.store.get(rid), d.reasons[-1])
    else:
        would = decide(f, {**policy, "mode": "auto-fix"}, ctx)  # what auto-fix mode would do
        log.warning(f"OBSERVE {ns}/{workload} [{f.kind}] confidence={d.confidence}: "
                    f"in auto-fix mode this would {would.action} ({would.reasons[-1]}) | record {rid}")
