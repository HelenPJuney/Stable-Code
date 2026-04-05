# [ START: CALL ENTRY CHECK ]
#       |
#       v
# +------------------------------------------+
# | should_reject_call()                     |
# | * Entry point for business logic         |
# +------------------------------------------+
#       |
#       |----> is_within_business_hours()
#       |      * Check current time vs 9AM-6PM
#       |      * Check IGNORE_BUSINESS_HOURS env
#       |
#       |----> is_holiday_mode()
#       |      * Check manual holiday toggle
#       |      * Auto-expiry check via _holiday_until
#       v
# +------------------------------------------+
# | [ Decision Point ]                       |
# | * If OUTSIDE hours OR Holiday active     |
# |   --> Return True (Reject)               |
# | * If INSIDE hours AND No Holiday         |
# |   --> Return False (Accept)              |
# +------------------------------------------+
#       |
#       | (If Rejected)
#       |----> get_offline_tts_message()
#       |      * Return holiday msg OR 
#       |      * Return standard "Closed" msg
#       v
# [ END: STATUS RETURNED ]



from datetime import datetime, time as dtime
import pytz
import os

TIMEZONE = "Asia/Kolkata"  # IST
WORK_START = dtime(9, 0)   # 9:00 AM
WORK_END   = dtime(18, 0)  # 6:00 PM

# In-memory holiday state
_holiday_active = False
_holiday_message = ""
_holiday_until = None  # datetime — if set, holiday mode is active until this time


def is_within_business_hours() -> bool:
    """Check if current time is within 9 AM - 6 PM IST."""
    if os.getenv("IGNORE_BUSINESS_HOURS", "false").lower() in ("true", "1", "yes"):
        return True
    now = datetime.now(pytz.timezone(TIMEZONE))
    return WORK_START <= now.time() <= WORK_END


def is_holiday_mode() -> bool:
    """Check if holiday override is active."""
    global _holiday_active, _holiday_until, _holiday_message
    if _holiday_until and datetime.now(pytz.timezone(TIMEZONE)) > _holiday_until:
        _holiday_active = False
        _holiday_until = None
        _holiday_message = ""
    return _holiday_active


def set_holiday(message: str, until: datetime):
    """Agent sets holiday mode with custom TTS message."""
    global _holiday_active, _holiday_message, _holiday_until
    _holiday_active = True
    _holiday_message = message
    _holiday_until = until


def clear_holiday():
    """Clear holiday mode manually."""
    global _holiday_active, _holiday_message, _holiday_until
    _holiday_active = False
    _holiday_message = ""
    _holiday_until = None


def get_offline_tts_message() -> str:
    """Get the TTS message to play for callers outside business hours."""
    if is_holiday_mode():
        return _holiday_message or "We are currently closed for a holiday. Please call back on the next working day."
    return (
        "Thank you for calling SR Comsoft. We are available between 9 AM and 6 PM, "
        "Monday through Saturday. Please call back during our business hours. "
        "We look forward to assisting you."
    )


def should_reject_call() -> bool:
    """Returns True if the call should be rejected with an offline TTS message."""
    return not is_within_business_hours() or is_holiday_mode()


def get_status() -> dict:
    """Return current business hours status info."""
    now = datetime.now(pytz.timezone(TIMEZONE))
    return {
        "is_open": is_within_business_hours() and not is_holiday_mode(),
        "current_time": now.isoformat(),
        "work_start": str(WORK_START),
        "work_end": str(WORK_END),
        "timezone": TIMEZONE,
        "is_holiday": is_holiday_mode(),
        "holiday_message": _holiday_message if _holiday_active else "",
    }
