from selfheal.detector import CRASH, IMAGE, OOM, detect


def pod(cs, deleting=False):
    meta = {"name": "p", "namespace": "demo"}
    if deleting:
        meta["deletionTimestamp"] = "2026-01-01T00:00:00Z"
    return {"metadata": meta, "status": {"containerStatuses": [cs]}}


OOM_STATUS = {"name": "hog", "restartCount": 5,
              "lastState": {"terminated": {"reason": "OOMKilled", "exitCode": 137}},
              "state": {"waiting": {"reason": "CrashLoopBackOff"}}}


def test_oom_wins_over_crashloop():
    [f] = detect(pod(OOM_STATUS))
    assert (f.kind, f.exit_code, f.restarts, f.container) == (OOM, 137, 5, "hog")


def test_crashloop():
    cs = {"name": "app", "restartCount": 3,
          "lastState": {"terminated": {"reason": "Error", "exitCode": 1}},
          "state": {"waiting": {"reason": "CrashLoopBackOff"}}}
    [f] = detect(pod(cs))
    assert (f.kind, f.exit_code) == (CRASH, 1)


def test_image_pull_both_reasons():
    for reason in ("ImagePullBackOff", "ErrImagePull"):
        cs = {"name": "app", "image": "nginx:nope", "state": {"waiting": {"reason": reason}}}
        [f] = detect(pod(cs))
        assert (f.kind, f.image) == (IMAGE, "nginx:nope")


def test_healthy_pod_has_no_failures():
    cs = {"name": "web", "restartCount": 0, "state": {"running": {}}}
    assert detect(pod(cs)) == []


def test_terminating_pod_is_ignored():
    assert detect(pod(OOM_STATUS, deleting=True)) == []


def test_exit_137_without_oom_reason_is_a_suspected_oom():
    cs = {"name": "hog", "restartCount": 2,
          "lastState": {"terminated": {"reason": "Error", "exitCode": 137}},
          "state": {"waiting": {"reason": "CrashLoopBackOff"}}}
    [f] = detect(pod(cs))
    assert (f.kind, f.suspected) == (OOM, True)
