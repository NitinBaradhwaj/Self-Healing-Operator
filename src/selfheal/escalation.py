"""Stage 4b: hand a problem to a human.

For now this logs a clear summary. Stage D adds the LLM diagnosis and Slack.
"""
import logging
from typing import Any

log = logging.getLogger("selfheal")


def escalate(record: dict[str, Any], why: str) -> None:
    target = record.get("target") or {}
    proposal = f" | proposed fix: memory limit -> {target['limit']}" if target.get("limit") else ""
    reasons = "; ".join(record.get("reasons") or [])
    log.warning(
        f"ESCALATE {record['namespace']}/{record['workload']} [{record['failure']}] "
        f"confidence={record.get('confidence')}: {why}{proposal} | reasons: {reasons} | record {record['id']}"
    )
