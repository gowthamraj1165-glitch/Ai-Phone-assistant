"""Request authentication.

HTTP webhook:  validated with Twilio's X-Twilio-Signature (HMAC-SHA1 over URL + form params).
WebSocket:     Twilio <Stream> URLs cannot carry query strings, so after validating the webhook we
               mint a short-lived HMAC token, pass it as a <Parameter>, and verify it on the
               WebSocket "start" event. Only calls that went through the validated webhook can
               open a media stream.
"""
from __future__ import annotations

import hashlib
import hmac
import time

from twilio.request_validator import RequestValidator


def is_valid_twilio_request(auth_token: str, url: str, params: dict[str, str], signature: str | None) -> bool:
    if not signature:
        return False
    return RequestValidator(auth_token).validate(url, params, signature)


def _sign(key: bytes, call_sid: str, expires: int) -> str:
    return hmac.new(key, f"{call_sid}.{expires}".encode(), hashlib.sha256).hexdigest()


def make_stream_token(key: bytes, call_sid: str, ttl: int) -> str:
    expires = int(time.time()) + ttl
    return f"{expires}.{_sign(key, call_sid, expires)}"


def verify_stream_token(key: bytes, call_sid: str, token: str | None) -> bool:
    if not token or "." not in token:
        return False
    exp_str, sig = token.split(".", 1)
    try:
        expires = int(exp_str)
    except ValueError:
        return False
    if expires < time.time():
        return False
    return hmac.compare_digest(sig, _sign(key, call_sid, expires))
