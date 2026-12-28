"""Stage 4a: apply a fix, verify it, roll it back if it didn't work.

Crash-safe: the intent is written (PLANNED) before the patch, and check_due()
resumes any unfinished record after a restart.
"""
import logging
import time
from typing import Any, Callable

from kubernetes.client.rest import ApiException

from selfheal.audit import AuditStore
from selfheal.decision import Decision
from selfheal.detector import Failure
from selfheal.k8s import ANNOT_ID, Kube
from selfheal.quantity import to_bytes, to_mi

log = logging.getLogger("selfheal")
Escalate = Callable[[dict[str, Any], str], None]


class Remediator:
    def __init__(self, kube: Kube, store: AuditStore, escalate: Escalate) -> None:
        self.kube = kube
        self.store = store
        self.escalate = escalate

    def apply(self, ns: str, workload: str, f: Failure, policy: dict[str, Any],
              d: Decision, original: dict[str, str | None]) -> str:
        assert d.new_limit is not None
        target = {"limit": to_mi(d.new_limit),
                  "request": to_mi(d.new_request) if d.new_request is not None else None}
        verify_s = int(policy.get("verifyAfterMinutes", 5)) * 60

        # 1. Write-ahead: record the intent before touching anything.
        rid = self.store.create(
            namespace=ns, workload=workload, container=f.container, failure=f.kind,
            action="auto-fix", state="PLANNED", confidence=d.confidence, reasons=d.reasons,
            original=original, target=target, verify_at=time.time() + verify_s)

        # 2. Server-side dry run, then the real patch.
        try:
            self.kube.patch_memory(ns, workload, f.container, target["limit"], target["request"], rid, dry_run=True)
            self.kube.patch_memory(ns, workload, f.container, target["limit"], target["request"], rid)
        except ApiException as e:
            self.store.update(rid, state="FAILED", detail=f"patch refused: {e.status} {e.reason}")
            self.escalate(self.store.get(rid), f"the API server refused the fix ({e.status} {e.reason})")
            return rid

        self.store.update(rid, state="APPLIED")
        log.warning(f"AUTO-FIX {ns}/{workload}: memory limit {original['limit']} -> {target['limit']} "
                    f"(confidence {d.confidence}, record {rid}); verifying in {verify_s // 60} min")
        return rid

    def check_due(self) -> None:
        """Advance every unfinished record. Runs on startup and every 15 s."""
        now = time.time()
        for rec in self.store.unfinished():
            try:
                self._advance(rec, now)
            except ApiException as e:
                if e.status == 404:
                    self.store.update(rec["id"], state="FAILED", detail="the workload no longer exists")
                else:
                    log.warning(f"could not check record {rec['id']}: {e.status} {e.reason}")

    def _advance(self, rec: dict[str, Any], now: float) -> None:
        rid, ns, name, c = rec["id"], rec["namespace"], rec["workload"], rec["container"]

        if rec["state"] == "PLANNED":
            # Only possible after a crash between writing the intent and patching.
            dep = self.kube.deployment(ns, name)
            lim, _ = self.kube.container_memory_raw(dep, c)
            patched = ((dep.metadata.annotations or {}).get(ANNOT_ID) == rid
                       and lim is not None and to_bytes(lim) == to_bytes(rec["target"]["limit"]))
            if patched:
                self.store.update(rid, state="APPLIED", detail="recovered after restart: the patch had landed")
                log.warning(f"RECOVERED {ns}/{name}: record {rid} was applied before a restart; verifying")
            else:
                self.store.update(rid, state="FAILED", detail="interrupted before the patch; nothing changed")
                log.warning(f"RECOVERED {ns}/{name}: record {rid} never reached the cluster; abandoned")
            return

        if rec["verify_at"] > now:
            return

        self.store.update(rid, state="VERIFYING")
        outcome, why = self.kube.fix_outcome(ns, name, c, rec["target"]["limit"])
        if outcome == "healthy":
            self.store.update(rid, state="SUCCEEDED", detail=why)
            log.warning(f"VERIFIED {ns}/{name}: fix worked, {why} (record {rid})")
        elif outcome == "superseded":
            self.store.update(rid, state="FAILED", detail=why)
            self.escalate(self.store.get(rid), why)
        else:
            orig = rec["original"]
            restore_request = orig["request"] if rec["target"]["request"] is not None else None
            self.kube.patch_memory(ns, name, c, orig["limit"], restore_request, rid)
            self.store.update(rid, state="ROLLED_BACK", detail=why)
            log.warning(f"ROLLED BACK {ns}/{name}: {why}; restored memory limit {orig['limit']} (record {rid})")
            self.escalate(self.store.get(rid), f"the fix did not work ({why}); rolled back to {orig['limit']}")
