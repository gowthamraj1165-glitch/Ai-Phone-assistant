"""Stateful audio transcoders between Twilio and Gemini.

Twilio  <->  8 kHz, mono, 8-bit mu-law (G.711), base64 in JSON
Gemini  in:  16 kHz, mono, 16-bit PCM little-endian
Gemini  out: 24 kHz, mono, 16-bit PCM little-endian

Resampler state is carried across chunks so there are no clicks at chunk boundaries.
`audioop` was removed from the stdlib in Python 3.13; the `audioop-lts` package provides it.
"""
from __future__ import annotations

import audioop

TWILIO_RATE = 8000
GEMINI_IN_RATE = 16000
GEMINI_OUT_RATE = 24000
SAMPLE_WIDTH = 2  # bytes (16-bit)


class TwilioToGemini:
    """mu-law 8 kHz  ->  PCM16 16 kHz."""

    def __init__(self) -> None:
        self._state = None

    def convert(self, mulaw: bytes) -> bytes:
        pcm8k = audioop.ulaw2lin(mulaw, SAMPLE_WIDTH)
        pcm16k, self._state = audioop.ratecv(pcm8k, SAMPLE_WIDTH, 1, TWILIO_RATE, GEMINI_IN_RATE, self._state)
        return pcm16k


class GeminiToTwilio:
    """PCM16 24 kHz  ->  mu-law 8 kHz. Handles chunks split mid-sample."""

    def __init__(self) -> None:
        self._state = None
        self._carry = b""

    def convert(self, pcm24k: bytes) -> bytes:
        data = self._carry + pcm24k
        usable = len(data) - (len(data) % SAMPLE_WIDTH)
        data, self._carry = data[:usable], data[usable:]
        if not data:
            return b""
        pcm8k, self._state = audioop.ratecv(data, SAMPLE_WIDTH, 1, GEMINI_OUT_RATE, TWILIO_RATE, self._state)
        return audioop.lin2ulaw(pcm8k, SAMPLE_WIDTH)

    def reset(self) -> None:
        """Call after an interruption so stale samples don't bleed into the next utterance."""
        self._state = None
        self._carry = b""
