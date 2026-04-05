# [ START: CALLER ENTERS QUEUE ]
#       |
#       v
# +------------------------------------------+
# | enqueue_caller()                         |
# | * Calculate position & wait_seconds      |
# | * Create entry with state: 'queued'      |
# +------------------------------------------+
#       |
#       |----> _countdown_loop() (Async Task)
#       |      * Every 60s: Get current position
#       |      * Trigger TTS announcement to room
#       v
# +------------------------------------------+
# | [ QUEUE MAINTENANCE ]                    |
# | * get_caller_position(): Real-time check |
# | * find_caller(): Locate session          |
# +------------------------------------------+
#       |
#       | (Choice A: Agent Accepts)     (Choice B: Caller Hangs Up)
#       v                               v
# +---------------------------+   +---------------------------+
# | pop_caller()              |   | dequeue_caller(abandoned) |
# | * Cancel TTS task         |   | * Cancel TTS task         |
# | * Return entry to agent   |   | * db.update_call_log()    |
# +---------------------------+   | * db.add_to_outbound()    |
#       |                         | * send_abandoned_email()  |
#       v                         +---------------------------+
# [ END: CONNECTED TO AGENT ]               |
#                                           v
#                                 [ END: QUEUED FOR CALLBACK ]




import asyncio
import logging
import time
from collections import deque
from typing import Optional

from . import db
from .email_service import send_abandoned_call_email

logger = logging.getLogger("callcenter.queue_engine")

# ── In-memory for realtime speed (persisted to DB as well) ──────────────────
_department_queues: dict[str, deque] = {}
# Each entry: {session_id, room_id, caller_id, user_email, department, joined_at, countdown_task, state, call_log_id}

_WAIT_PER_CALLER_SEC = 120  # 2 minutes per person


def _ensure_dept(department: str):
    if department not in _department_queues:
        _department_queues[department] = deque()


async def enqueue_caller(session_id: str, room_id: str, caller_id: str,
                          user_email: str, department: str,
                          user_id: int, call_log_id: int,
                          skip_outbound: bool = False) -> dict:
    """
    Add caller to department queue.
    Returns { position, wait_seconds, wait_message }.
    Also starts the TTS countdown loop for this caller.
    """
    _ensure_dept(department)
    queue = _department_queues[department]

    position = len(queue) + 1
    wait_seconds = position * _WAIT_PER_CALLER_SEC

    entry = {
        "session_id": session_id,
        "room_id": room_id,
        "caller_id": caller_id,
        "user_email": user_email,
        "department": department,
        "joined_at": time.time(),
        "countdown_task": None,
        "state": "queued",
        "call_log_id": call_log_id,
        "user_id": user_id,
        "skip_outbound": skip_outbound,
    }

    queue.append(entry)

    # Start TTS countdown loop
    task = asyncio.create_task(_countdown_loop(session_id, room_id, department))
    entry["countdown_task"] = task

    mins = wait_seconds // 60
    wait_message = f"Your wait time is roughly {mins} minute{'s' if mins != 1 else ''}."

    logger.info("Enqueued %s in %s at position %d (wait ~%ds)", session_id, department, position, wait_seconds)

    return {
        "position": position,
        "wait_seconds": wait_seconds,
        "wait_message": wait_message,
    }


async def dequeue_caller(session_id: str, reason: str = "completed") -> Optional[dict]:
    """
    Remove caller from queue.
    reason = 'completed' | 'abandoned'
    If 'abandoned': update call_log, add to outbound_queue, fire email.
    If 'completed': update call_log status.
    """
    removed = None
    for dept, queue in _department_queues.items():
        new_queue = deque()
        for e in queue:
            if e["session_id"] == session_id:
                removed = e
                # Cancel countdown
                if e.get("countdown_task") and not e["countdown_task"].done():
                    e["countdown_task"].cancel()
            else:
                new_queue.append(e)
        _department_queues[dept] = new_queue

    if not removed:
        return None

    wait_sec = int(time.time() - removed["joined_at"])

    if reason == "abandoned":
        try:
            await db.update_call_log_status(
                session_id, "abandoned", wait_seconds=wait_sec
            )
            if not removed.get("skip_outbound"):
                # Add to outbound queue
                await db.add_to_outbound_queue(
                    removed["call_log_id"], removed["user_email"], removed["department"]
                )
                # Fire email (non-blocking)
                asyncio.create_task(send_abandoned_call_email(removed["user_email"], removed["department"]))
                logger.info("Abandoned call %s → outbound queue + email", session_id)
            else:
                logger.info("Abandoned call %s → outbound skipped", session_id)
        except Exception as exc:
            logger.error("Abandonment processing error: %s", exc)
    elif reason == "completed":
        try:
            await db.update_call_log_status(
                session_id, "completed", wait_seconds=wait_sec
            )
        except Exception as exc:
            logger.error("Completion processing error: %s", exc)

    return removed


async def get_queue_for_department(department: str) -> list[dict]:
    _ensure_dept(department)
    result = []
    for idx, e in enumerate(_department_queues[department]):
        result.append({
            "session_id": e["session_id"],
            "room_id": e["room_id"],
            "caller_id": e["caller_id"],
            "user_email": e["user_email"],
            "department": e["department"],
            "wait_sec": round(time.time() - e["joined_at"]),
            "position": idx + 1,
            "state": e["state"],
        })
    return result


async def get_all_queues() -> dict:
    result = {}
    for dept in _department_queues:
        result[dept] = await get_queue_for_department(dept)
    return result


def get_caller_position(session_id: str) -> tuple[int, int]:
    """Returns (position, estimated_wait_seconds) for a caller."""
    for dept, queue in _department_queues.items():
        queued = [e for e in queue if e.get("state") == "queued"]
        for idx, e in enumerate(queued):
            if e["session_id"] == session_id:
                pos = idx + 1
                return pos, pos * _WAIT_PER_CALLER_SEC
    return 0, 0


def find_caller(session_id: str) -> Optional[dict]:
    """Find a caller entry across all department queues."""
    for dept, queue in _department_queues.items():
        for e in queue:
            if e["session_id"] == session_id:
                return e
    return None


async def pop_caller(session_id: str) -> Optional[dict]:
    """Pop a caller from queue (for agent accept). Cancel countdown."""
    for dept, queue in _department_queues.items():
        new_queue = deque()
        removed = None
        for e in queue:
            if e["session_id"] == session_id:
                removed = e
                if e.get("countdown_task") and not e["countdown_task"].done():
                    e["countdown_task"].cancel()
            else:
                new_queue.append(e)
        _department_queues[dept] = new_queue
        if removed:
            return removed
    return None


# ═══════════════════════════════════════════════════════════════════════════════
# TTS Countdown Loop
# ═══════════════════════════════════════════════════════════════════════════════

async def _countdown_loop(session_id: str, room_name: str, department: str):
    """
    Periodic Piper TTS announcements to the waiting caller.
    Uses the EXISTING _send_tts_data_message() from livekit/receiver.py.
    """
    # Wait for client to join
    await asyncio.sleep(2.5)

    try:
        from livekit.receiver import _send_tts_data_message
    except ImportError:
        logger.warning("Could not import _send_tts_data_message from receiver")
        return

    # Initial announcement
    pos, wait = get_caller_position(session_id)
    if pos == 0:
        return

    mins = wait // 60
    if mins <= 5:
        msg = (
            f"Our agents are busy right now. You are at position {pos} in the queue. "
            f"Approximate wait time: {mins} minute{'s' if mins != 1 else ''}."
        )
    else:
        msg = (
            "We sincerely apologize for the extended wait. Our team is working hard "
            "to assist everyone as quickly as possible. We truly appreciate your patience "
            "and will be with you very shortly."
        )

    await _send_tts_data_message(room_name, session_id, msg)

    # Repeat every 60 seconds
    while True:
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            break

        # Check if caller still in queue
        if not find_caller(session_id):
            break

        pos, wait = get_caller_position(session_id)
        if pos == 0:
            break

        mins = wait // 60
        if mins <= 5:
            msg = (
                f"Please wait, you are number {pos} in the queue. "
                f"Your estimated wait time is {mins} minute{'s' if mins != 1 else ''}."
            )
        else:
            msg = (
                "We sincerely apologize for the extended wait. Our team is working hard "
                "to assist everyone as quickly as possible. We truly appreciate your patience "
                "and will be with you very shortly."
            )

        await _send_tts_data_message(room_name, session_id, msg)
