"""Stage 1: recognise the three known failure patterns in a pod's status.

Pure functions with no Kubernetes calls, so they are easy to unit-test.
"""
from dataclasses import dataclass
from typing import Any, Mapping

OOM = "OOMKilled"
CRASH = "CrashLoopBackOff"
IMAGE = "ImagePullBackOff"


@dataclass(frozen=True)
class Failure:
    kind: str
    container: str
    restarts: int
    exit_code: int | None = None
    image: str | None = None
    suspected: bool = False  # OOM inferred from exit 137, not reported as OOMKilled


def detect(pod: Mapping[str, Any]) -> list[Failure]:
    """Return one Failure per broken container. Terminating pods are ignored."""
    if (pod.get("metadata") or {}).get("deletionTimestamp"):
        return []

    failures: list[Failure] = []
    for cs in (pod.get("status") or {}).get("containerStatuses") or []:
        name = cs.get("name", "")
        restarts = int(cs.get("restartCount", 0))
        last_terminated = (cs.get("lastState") or {}).get("terminated") or {}
        waiting = (cs.get("state") or {}).get("waiting") or {}

        # Check OOM first: an OOMKilled pod also shows CrashLoopBackOff while it waits.
        # Read lastState, not the STATUS column, which can say "Error" for an OOM kill.
        if last_terminated.get("reason") == OOM:
            failures.append(Failure(OOM, name, restarts, last_terminated.get("exitCode")))
        elif waiting.get("reason") == CRASH and last_terminated.get("exitCode") == 137:
            # Killed by SIGKILL. The runtime sometimes reports an OOM kill as "Error"
            # with exit 137, so treat it as a suspected OOM with lower confidence.
            failures.append(Failure(OOM, name, restarts, 137, suspected=True))
        elif waiting.get("reason") == CRASH:
            failures.append(Failure(CRASH, name, restarts, last_terminated.get("exitCode")))
        elif waiting.get("reason") in (IMAGE, "ErrImagePull"):
            failures.append(Failure(IMAGE, name, restarts, image=cs.get("image")))
    return failures
