"""Day 3: detect the three failure patterns and log them. No fixes yet."""
import kopf


@kopf.on.event("", "v1", "pods")
def detect_failures(event, body, name, namespace, logger, **_):
    if event.get("type") == "DELETED":
        return

    for cs in body.get("status", {}).get("containerStatuses") or []:
        container = cs.get("name")
        restarts = cs.get("restartCount", 0)
        last_terminated = (cs.get("lastState") or {}).get("terminated") or {}
        waiting = (cs.get("state") or {}).get("waiting") or {}

        # Check OOM first: an OOMKilled pod also shows CrashLoopBackOff while it waits.
        if last_terminated.get("reason") == "OOMKilled":
            logger.warning(
                f"OOMKilled detected: {namespace}/{name} container={container} "
                f"exit={last_terminated.get('exitCode')} restarts={restarts}"
            )
        elif waiting.get("reason") == "CrashLoopBackOff":
            logger.warning(
                f"CrashLoopBackOff detected: {namespace}/{name} container={container} "
                f"last_exit={last_terminated.get('exitCode')} restarts={restarts}"
            )
        elif waiting.get("reason") in ("ImagePullBackOff", "ErrImagePull"):
            logger.warning(
                f"ImagePullBackOff detected: {namespace}/{name} container={container} "
                f"image={cs.get('image')}"
            )
