"""Stage 2: decide whether to act, wait, escalate or only observe.

Pure logic: every fact it needs from the cluster arrives in a Context,
so each guardrail can be unit-tested without Kubernetes.
The LLM never feeds into this module: only these rules can authorise a change.
"""
import math
from dataclasses import dataclass, field
from typing import Any, Mapping

from selfheal.detector import OOM, Failure
from selfheal.quantity import MI, to_bytes

ACT_THRESHOLD = 0.8      # auto-fix only at or above this confidence
PROPOSE_THRESHOLD = 0.5  # escalations at or above this include the proposed fix


@dataclass
class Context:
    """Facts about the workload, gathered by the Kubernetes layer."""
    current_limit: int | None = None          # bytes
    current_request: int | None = None        # bytes
    replicas: int = 1
    gitops_managed: bool = False
    hpa_scales_on_memory: bool = False
    vpa_active: bool = False
    opted_out: bool = False
    protected_namespace: bool = False
    breaker_open: bool = False
    attempts_24h: int = 0
    actions_last_hour_ns: int = 0
    minutes_since_last_action: float | None = None
    recent_image_change: bool = False
    other_failure_kinds: int = 0
    previous_success: bool = False
    node_allocatable: int | None = None       # smallest node, bytes
    limitrange_max: int | None = None         # bytes
    quota_headroom: int | None = None         # bytes left in limits.memory quota


@dataclass
class Decision:
    action: str  # "auto-fix" | "escalate" | "observe" | "wait"
    confidence: float
    reasons: list[str] = field(default_factory=list)
    new_limit: int | None = None    # bytes
    new_request: int | None = None  # bytes; None = leave the request alone


def score(f: Failure, ctx: Context) -> tuple[float, list[str]]:
    """Rule-based confidence that this is exactly the known, fixable problem."""
    if f.kind != OOM:
        return 0.0, [f"{f.kind} is escalate-only by design"]

    reasons: list[str] = []
    if f.suspected:
        s = 0.4
        reasons.append("exit 137 (SIGKILL) without an OOMKilled reason: suspected OOM (+0.4)")
    elif f.exit_code == 137:
        s = 0.6
        reasons.append("exact OOMKilled signature, exit 137 (+0.6)")
    else:
        s = 0.4
        reasons.append(f"OOMKilled with unusual exit code {f.exit_code} (+0.4)")
    if f.restarts >= 3:
        s += 0.2
        reasons.append(f"repeated: {f.restarts} restarts (+0.2)")
    if ctx.previous_success:
        s += 0.1
        reasons.append("the same fix worked on this workload before (+0.1)")
    if ctx.recent_image_change:
        s -= 0.4
        reasons.append("image changed in the last 30 min, likely a code regression (-0.4)")
    if ctx.other_failure_kinds:
        s -= 0.3
        reasons.append("several different failure types at once (-0.3)")
    return round(min(max(s, 0.0), 1.0), 2), reasons


def _ceiling(oom: Mapping[str, Any], ctx: Context) -> int:
    caps = [to_bytes(oom.get("ceilingMemory", "2Gi"))]
    if ctx.node_allocatable:
        caps.append(ctx.node_allocatable * int(oom.get("ceilingPercentOfNode", 50)) // 100)
    if ctx.limitrange_max:
        caps.append(ctx.limitrange_max)
    return min(caps) // MI * MI


def propose(policy: Mapping[str, Any], ctx: Context) -> tuple[int | None, int | None, str | None]:
    """Work out the new limit (and request), or say why there isn't one.

    Attempt n sets limit = original * (1 + pct)^n, computed from the current
    (rolled-back) value, so a retry never compounds on a half-applied change.
    """
    oom = policy.get("oomKill") or {}
    cur = ctx.current_limit
    if cur is None:
        return None, None, "container has no memory limit set"
    ceiling = _ceiling(oom, ctx)
    if cur >= ceiling:
        return None, None, f"already at the ceiling ({cur // MI}Mi)"
    pct = int(oom.get("maxMemoryIncreasePercent", 25))
    step = (1 + pct / 100) ** (ctx.attempts_24h + 1)
    new = min(math.ceil(cur * step / MI) * MI, ceiling)
    # Keep the QoS class: if request == limit (Guaranteed), raise both.
    new_request = new if ctx.current_request == cur else None
    return new, new_request, None


def decide(f: Failure, policy: Mapping[str, Any], ctx: Context) -> Decision:
    mode = policy.get("mode", "observe")
    conf, reasons = score(f, ctx)

    if ctx.protected_namespace or ctx.opted_out:
        return Decision("observe", conf, reasons + ["workload is protected or opted out; never touched"])
    if mode == "observe":
        return Decision("observe", conf, reasons + ["policy mode is observe"])

    new, new_req, problem = propose(policy, ctx) if f.kind == OOM else (None, None, None)

    def escalate(why: str) -> Decision:
        show = conf >= PROPOSE_THRESHOLD
        return Decision("escalate", conf, reasons + [why], new if show else None, new_req if show else None)

    if mode == "escalate-only":
        return escalate("policy mode is escalate-only")
    if f.kind != OOM:
        return escalate("only OOMKilled is auto-fixed in this version")
    if ctx.breaker_open:
        return escalate("circuit breaker open: many workloads failing at once")
    if ctx.gitops_managed:
        return escalate("managed by Argo CD; the change must go through Git")
    if ctx.vpa_active:
        return escalate("a VPA owns this workload's resources")

    cooldown = int(policy.get("cooldownMinutes", 30))
    if ctx.minutes_since_last_action is not None and ctx.minutes_since_last_action < cooldown:
        return Decision("wait", conf, reasons + [
            f"cooldown: last action {ctx.minutes_since_last_action:.1f} min ago (< {cooldown})"])

    max_attempts = int((policy.get("oomKill") or {}).get("maxAttempts", 2))
    if ctx.attempts_24h >= max_attempts:
        return escalate(f"max attempts reached ({ctx.attempts_24h}/{max_attempts} in 24h)")
    if ctx.actions_last_hour_ns >= int(policy.get("maxActionsPerHour", 3)):
        return escalate("namespace rate limit reached")
    if problem:
        return escalate(problem)
    if conf < ACT_THRESHOLD:
        return escalate(f"confidence {conf} is below {ACT_THRESHOLD}")
    if new_req is not None and ctx.hpa_scales_on_memory:
        return escalate("an HPA scales on memory; raising the request would change its scaling")
    assert new is not None and ctx.current_limit is not None
    if ctx.quota_headroom is not None and (new - ctx.current_limit) * ctx.replicas > ctx.quota_headroom:
        return escalate("the namespace ResourceQuota has no room for the increase")

    return Decision("auto-fix", conf, reasons + ["all guardrails passed"], new, new_req)
