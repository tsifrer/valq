import json
from datetime import timedelta


class PayloadError(Exception):
    pass


def qualified_name(fn):
    return f"{fn.__module__}.{fn.__qualname__}"


def to_ms(name, value):
    if value is None:
        return None
    if isinstance(value, timedelta):
        value = value.total_seconds()
    ms = int(value * 1000)
    if ms < 0:
        raise ValueError(f"{name} must not be negative")
    return ms


def timeout_ms(name, value):
    ms = to_ms(name, value)
    if not ms:
        raise ValueError(f"{name} must be a positive duration")
    return ms


def encode_payload(args, kwargs):
    return json.dumps({"args": list(args), "kwargs": kwargs}).encode()


def decode_payload(data):
    try:
        payload = json.loads(data)
        return payload["args"], payload["kwargs"]
    except Exception as e:
        raise PayloadError(f"payload cannot be decoded: {e!r}") from e
