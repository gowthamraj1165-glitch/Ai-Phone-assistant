"""Configuration and secret management.

Secrets are never hard-coded and never logged. They are loaded (in priority order) from:
  1. GEMINI_API_KEY_FILE  - a file path (Docker/Kubernetes secret mount, rotated without restart)
  2. GEMINI_API_KEYS      - comma-separated list (primary + fallbacks for rotation / quota failover)
  3. GEMINI_API_KEY       - single key
"""
from __future__ import annotations

import logging
from functools import lru_cache
from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_SYSTEM_PROMPT = (
    "You are a friendly, concise voice assistant on a phone call. "
    "Speak naturally in short sentences, avoid lists and markdown, and ask one question at a time. "
    "If the caller interrupts, stop and listen."
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Public HTTPS base URL that Twilio can reach (e.g. https://abc.ngrok.app). No trailing slash.
    public_base_url: str

    # Twilio
    twilio_auth_token: SecretStr
    validate_twilio_signature: bool = True
    # Secret used to sign the short-lived token handed to the media stream. Defaults to the Twilio token.
    stream_token_secret: SecretStr | None = None
    stream_token_ttl_seconds: int = 60

    # Gemini
    gemini_api_key: SecretStr | None = None
    gemini_api_keys: SecretStr | None = None
    gemini_api_key_file: Path | None = None
    gemini_model: str = "gemini-2.5-flash-native-audio-preview-09-2025"
    gemini_voice: str = "Puck"
    system_prompt: str = DEFAULT_SYSTEM_PROMPT
    greeting_prompt: str = "Greet the caller warmly in one short sentence and ask how you can help."
    gemini_max_reconnects: int = 5

    # Operational limits
    max_concurrent_calls: int = 20
    max_call_seconds: int = 900
    log_level: str = "INFO"

    @property
    def base_url(self) -> str:
        return self.public_base_url.rstrip("/")

    @property
    def websocket_url(self) -> str:
        return self.base_url.replace("https://", "wss://", 1).replace("http://", "ws://", 1) + "/media-stream"

    @property
    def token_signing_key(self) -> bytes:
        secret = self.stream_token_secret or self.twilio_auth_token
        return secret.get_secret_value().encode()

    def load_api_keys(self) -> list[str]:
        """Re-read keys on every call so a rotated secret file is picked up without a restart."""
        keys: list[str] = []
        if self.gemini_api_key_file and self.gemini_api_key_file.is_file():
            keys += [k.strip() for k in self.gemini_api_key_file.read_text().replace("\n", ",").split(",")]
        if self.gemini_api_keys:
            keys += [k.strip() for k in self.gemini_api_keys.get_secret_value().split(",")]
        if self.gemini_api_key:
            keys.append(self.gemini_api_key.get_secret_value().strip())
        seen: set[str] = set()
        return [k for k in keys if k and not (k in seen or seen.add(k))]

    def all_secret_values(self) -> list[str]:
        values = self.load_api_keys() + [self.twilio_auth_token.get_secret_value()]
        if self.stream_token_secret:
            values.append(self.stream_token_secret.get_secret_value())
        return [v for v in values if v]


@lru_cache
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]


class RedactingFilter(logging.Filter):
    """Scrubs known secret values from every log record (including exception text)."""

    def __init__(self, secrets: list[str]):
        super().__init__()
        self._secrets = [s for s in secrets if len(s) >= 8]

    def filter(self, record: logging.LogRecord) -> bool:
        if not self._secrets:
            return True
        msg = record.getMessage()
        for s in self._secrets:
            msg = msg.replace(s, "***")
        record.msg, record.args = msg, None
        if record.exc_info:
            record.exc_text = None  # force re-format, then scrub below
            import traceback

            text = "".join(traceback.format_exception(*record.exc_info))
            for s in self._secrets:
                text = text.replace(s, "***")
            record.exc_text = text
            record.exc_info = None
        return True


def configure_logging(settings: Settings) -> None:
    logging.basicConfig(
        level=settings.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    redactor = RedactingFilter(settings.all_secret_values())
    for handler in logging.getLogger().handlers:
        handler.addFilter(redactor)
