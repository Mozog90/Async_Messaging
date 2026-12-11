"""Small pure functions shared by the API, worker, and unit tests."""

from datetime import datetime, timezone

MAX_RETRIES = 2  # initial attempt plus two retries


def timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def initial_record(job_id: str, task: str) -> dict[str, str]:
    now = timestamp()
    return {
        "id": job_id,
        "task": task,
        "status": "queued",
        "attempts": "0",
        "result": "",
        "error": "",
        "created_at": now,
        "updated_at": now,
    }


def next_action(fail_mode: str, previous_attempts: int) -> str:
    """Whether simulated processing should succeed or raise a demo error."""
    if fail_mode == "always":
        return "fail"
    if fail_mode == "once" and previous_attempts == 0:
        return "fail"
    return "complete"


def retry_allowed(previous_attempts: int) -> bool:
    """Retry after unsuccessful attempt 0 or 1, not after attempt 2."""
    return previous_attempts < MAX_RETRIES


def public_job(record: dict[str, str]) -> dict:
    return {
        "id": record["id"],
        "task": record["task"],
        "status": record["status"],
        "attempts": int(record["attempts"]),
        "result": record["result"] or None,
        "error": record["error"] or None,
        "created_at": record["created_at"],
        "updated_at": record["updated_at"],
    }
