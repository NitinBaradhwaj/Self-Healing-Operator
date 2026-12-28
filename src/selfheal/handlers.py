"""Day 4: detect failures and report which RemediationPolicy mode applies. No fixes yet."""
import kopf

DEFAULT_MODE = "observe"  # no policy in a namespace = safest behaviour


@kopf.index("selfheal.dev", "v1alpha1", "remediationpolicies")
def policies(namespace, spec, **_):
    """Keep an in-memory map of namespace -> policy spec, updated live by Kopf."""
    return {namespace: dict(spec)}


def policy_for(namespace, policies, logger):
    found = list(policies.get(namespace, []))
    if not found:
        return {"mode": DEFAULT_MODE}
    if len(found) > 1:
        logger.warning(f"{len(found)} RemediationPolicies in {namespace}; using the first one")
    return found[0]


@kopf.on.event("", "v1", "pods")
def detect_failures(event, body, name, namespace, logger, policies: kopf.Index, **_):
    if event.get("type") == "DELETED":
        return

    for cs in body.get("status", {}).get("containerStatuses") or []:
        container = cs.get("name")
        restarts = cs.get("restartCount", 0)
        last_terminated = (cs.get("lastState") or {}).get("terminated") or {}
        waiting = (cs.get("state") or {}).get("waiting") or {}

        # Check OOM first: an OOMKilled pod also shows CrashLoopBackOff while it waits.
        if last_terminated.get("reason") == "OOMKilled":
            failure = f"OOMKilled exit={last_terminated.get('exitCode')} restarts={restarts}"
        elif waiting.get("reason") == "CrashLoopBackOff":
            failure = f"CrashLoopBackOff last_exit={last_terminated.get('exitCode')} restarts={restarts}"
        elif waiting.get("reason") in ("ImagePullBackOff", "ErrImagePull"):
            failure = f"ImagePullBackOff image={cs.get('image')}"
        else:
            continue

        mode = policy_for(namespace, policies, logger).get("mode", DEFAULT_MODE)
        logger.warning(f"{failure} | {namespace}/{name} container={container} | policy mode={mode}")
