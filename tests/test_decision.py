from selfheal.decision import Context, decide, score
from selfheal.detector import CRASH, OOM, Failure
from selfheal.quantity import MI

AUTO = {"mode": "auto-fix", "cooldownMinutes": 30, "maxActionsPerHour": 3,
        "oomKill": {"maxMemoryIncreasePercent": 25, "maxAttempts": 2,
                    "ceilingMemory": "2Gi", "ceilingPercentOfNode": 50}}
OOM_FAIL = Failure(OOM, "hog", restarts=5, exit_code=137)


def ctx(**kw):
    base = dict(current_limit=128 * MI, current_request=128 * MI, node_allocatable=8 * 1024 * MI)
    base.update(kw)
    return Context(**base)


def test_happy_path_raises_limit_and_request_by_25_percent():
    d = decide(OOM_FAIL, AUTO, ctx())
    assert d.action == "auto-fix"
    assert d.confidence == 0.8
    assert d.new_limit == 160 * MI
    assert d.new_request == 160 * MI  # Guaranteed QoS kept


def test_burstable_pod_only_gets_a_new_limit():
    d = decide(OOM_FAIL, AUTO, ctx(current_request=64 * MI))
    assert d.action == "auto-fix" and d.new_request is None


def test_second_attempt_uses_a_bigger_step():
    d = decide(OOM_FAIL, AUTO, ctx(attempts_24h=1))
    assert d.new_limit == 200 * MI  # 128 * 1.25^2


def test_observe_mode_never_acts():
    assert decide(OOM_FAIL, {"mode": "observe"}, ctx()).action == "observe"


def test_escalate_only_mode():
    assert decide(OOM_FAIL, {**AUTO, "mode": "escalate-only"}, ctx()).action == "escalate"


def test_crashloop_is_never_auto_fixed():
    d = decide(Failure(CRASH, "app", restarts=9, exit_code=1), AUTO, ctx())
    assert d.action == "escalate" and d.new_limit is None


def test_few_restarts_escalates_with_a_proposal():
    d = decide(Failure(OOM, "hog", restarts=1, exit_code=137), AUTO, ctx())
    assert d.action == "escalate" and d.confidence == 0.6
    assert d.new_limit == 160 * MI  # >= 0.5, so the human sees the proposed fix


def test_recent_image_change_lowers_confidence():
    conf, _ = score(OOM_FAIL, ctx(recent_image_change=True))
    assert conf == 0.4
    assert decide(OOM_FAIL, AUTO, ctx(recent_image_change=True)).action == "escalate"


def test_cooldown_waits():
    assert decide(OOM_FAIL, AUTO, ctx(minutes_since_last_action=5)).action == "wait"


def test_max_attempts_escalates():
    d = decide(OOM_FAIL, AUTO, ctx(attempts_24h=2, minutes_since_last_action=60))
    assert d.action == "escalate" and "max attempts" in d.reasons[-1]


def test_rate_limit_escalates():
    assert decide(OOM_FAIL, AUTO, ctx(actions_last_hour_ns=3)).action == "escalate"


def test_ceiling_caps_the_increase():
    d = decide(OOM_FAIL, AUTO, ctx(current_limit=1900 * MI, current_request=1900 * MI))
    assert d.new_limit == 2048 * MI


def test_node_size_caps_the_ceiling():
    # 50% of a 1 GiB node = 512Mi
    d = decide(OOM_FAIL, AUTO, ctx(current_limit=500 * MI, current_request=500 * MI, node_allocatable=1024 * MI))
    assert d.new_limit == 512 * MI


def test_already_at_ceiling_escalates():
    d = decide(OOM_FAIL, AUTO, ctx(current_limit=2048 * MI, current_request=2048 * MI))
    assert d.action == "escalate" and "ceiling" in d.reasons[-1]


def test_gitops_vpa_breaker_and_protected():
    assert decide(OOM_FAIL, AUTO, ctx(gitops_managed=True)).action == "escalate"
    assert decide(OOM_FAIL, AUTO, ctx(vpa_active=True)).action == "escalate"
    assert decide(OOM_FAIL, AUTO, ctx(breaker_open=True)).action == "escalate"
    assert decide(OOM_FAIL, AUTO, ctx(protected_namespace=True)).action == "observe"
    assert decide(OOM_FAIL, AUTO, ctx(opted_out=True)).action == "observe"


def test_hpa_on_memory_blocks_raising_the_request():
    assert decide(OOM_FAIL, AUTO, ctx(hpa_scales_on_memory=True)).action == "escalate"
    # Burstable pod: only the limit changes, so the HPA is unaffected
    assert decide(OOM_FAIL, AUTO, ctx(hpa_scales_on_memory=True, current_request=64 * MI)).action == "auto-fix"


def test_quota_without_room_escalates():
    assert decide(OOM_FAIL, AUTO, ctx(quota_headroom=10 * MI)).action == "escalate"


def test_no_limit_set_escalates():
    assert decide(OOM_FAIL, AUTO, ctx(current_limit=None, current_request=None)).action == "escalate"


def test_suspected_oom_escalates_with_a_proposal():
    d = decide(Failure(OOM, "hog", restarts=5, exit_code=137, suspected=True), AUTO, ctx())
    assert d.action == "escalate" and d.confidence == 0.6 and d.new_limit == 160 * MI
