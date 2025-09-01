import time
from datetime import datetime, timezone

def rfc3339_timestamp_ns() -> str:
    """Return the current UTC time in RFC3339 format with nanosecond precision."""
    ts = time.time_ns()
    seconds, nanos = divmod(ts, 1_000_000_000)
    dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + f".{nanos:09d}Z"

def timestamp_sec() -> str:
    """Return the current UTC time in RFC3339 format with nanosecond precision."""
    ts = time.time_ns()
    seconds, nanos = divmod(ts, 1_000_000_000)
    dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + "Z"


if __name__ == "__main__":
    print(rfc3339_timestamp_ns())
    print(timestamp_sec())