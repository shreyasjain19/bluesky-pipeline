import json


def parse_event(msg):
    """Return (account id, seq). Bad messages give ("", None) instead of crashing."""
    try:
        payload = json.loads(msg)["payload"]
        return payload.get("did", ""), payload.get("seq")
    except (json.JSONDecodeError, KeyError, TypeError, AttributeError):
        return "", None