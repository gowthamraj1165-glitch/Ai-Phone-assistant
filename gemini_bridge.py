"""Resilient wrapper around one Gemini Live session for one phone call.

Features
  * Bounded inbound audio queue (drops oldest audio instead of growing latency under backpressure)
  * Automatic reconnect with exponential backoff
  * Session resumption handles + context-window compression (calls longer than the default session cap)
  * GoAway handling (server announces imminent disconnect -> reconnect proactively)
  * API-key failover: on repeated failures, rotate to the next configured key
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable

from google import genai
from google.genai import types

from .config import Settings

log = logging.getLogger(__name__)

AudioCallback = Callable[[bytes], Awaitable[None]]
EventCallback = Callable[[], Awaitable[None]]


class _ReconnectRequested(Exception):
    pass


class GeminiLiveBridge:
    def __init__(
        self,
        settings: Settings,
        on_audio: AudioCallback,
        on_interrupted: EventCallback,
        call_sid: str = "-",
    ) -> None:
        self._settings = settings
        self._on_audio = on_audio
        self._on_interrupted = on_interrupted
        self._tag = f"[{call_sid}]"
        self._inbound: asyncio.Queue[bytes] = asyncio.Queue(maxsize=200)  # ~4 s of 20 ms frames
        self._closed = asyncio.Event()
        self._resume_handle: str | None = None
        self._greeted = False
        self._key_index = 0

    # ------------------------------------------------------------------ public API
    def push_audio(self, pcm16k: bytes) -> None:
        """Non-blocking; called from the Twilio receive loop."""
        if self._inbound.full():
            try:
                self._inbound.get_nowait()  # drop oldest to keep latency bounded
            except asyncio.QueueEmpty:
                pass
        self._inbound.put_nowait(pcm16k)

    def close(self) -> None:
        self._closed.set()

    async def run(self) -> None:
        """Maintain a live session until closed. Raises only when reconnect attempts are exhausted."""
        failures = 0
        while not self._closed.is_set():
            keys = self._settings.load_api_keys()
            if not keys:
                raise RuntimeError("No Gemini API key configured")
            client = genai.Client(api_key=keys[self._key_index % len(keys)])
            try:
                async with client.aio.live.connect(
                    model=self._settings.gemini_model, config=self._build_config()
                ) as session:
                    log.info("%s Gemini session connected (key #%d)", self._tag, self._key_index % len(keys))
                    failures = 0
                    await self._run_session(session)
            except _ReconnectRequested:
                log.info("%s Gemini requested reconnect; resuming session", self._tag)
                continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # network error, auth/quota error, server close...
                if self._closed.is_set():
                    return
                failures += 1
                self._key_index += 1  # fail over to the next key if one exists
                if failures > self._settings.gemini_max_reconnects:
                    log.error("%s Gemini reconnect attempts exhausted: %s", self._tag, exc)
                    raise
                delay = min(0.5 * 2 ** (failures - 1), 8.0)
                log.warning("%s Gemini error (%s); retry %d in %.1fs", self._tag, exc, failures, delay)
                await asyncio.sleep(delay)

    # ------------------------------------------------------------------ internals
    def _build_config(self) -> types.LiveConnectConfig:
        return types.LiveConnectConfig(
            response_modalities=[types.Modality.AUDIO],
            system_instruction=types.Content(parts=[types.Part(text=self._settings.system_prompt)]),
            speech_config=types.SpeechConfig(
                voice_config=types.VoiceConfig(
                    prebuilt_voice_config=types.PrebuiltVoiceConfig(voice_name=self._settings.gemini_voice)
                )
            ),
            input_audio_transcription=types.AudioTranscriptionConfig(),
            output_audio_transcription=types.AudioTranscriptionConfig(),
            context_window_compression=types.ContextWindowCompressionConfig(
                sliding_window=types.SlidingWindow()
            ),
            session_resumption=types.SessionResumptionConfig(handle=self._resume_handle),
        )

    async def _run_session(self, session) -> None:
        if not self._greeted and not self._resume_handle:
            self._greeted = True
            await session.send_realtime_input(text=self._settings.greeting_prompt)

        sender = asyncio.create_task(self._sender(session), name="gemini-sender")
        receiver = asyncio.create_task(self._receiver(session), name="gemini-receiver")
        closer = asyncio.create_task(self._closed.wait(), name="gemini-closer")
        try:
            done, _ = await asyncio.wait({sender, receiver, closer}, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                if task is not closer:
                    task.result()  # re-raise failure / _ReconnectRequested
        finally:
            for task in (sender, receiver, closer):
                task.cancel()
            await asyncio.gather(sender, receiver, closer, return_exceptions=True)

    async def _sender(self, session) -> None:
        while True:
            chunk = await self._inbound.get()
            await session.send_realtime_input(audio=types.Blob(data=chunk, mime_type="audio/pcm;rate=16000"))

    async def _receiver(self, session) -> None:
        empty_passes = 0
        while True:
            got_any = False
            # session.receive() ends after each completed model turn, so loop to keep listening.
            async for msg in session.receive():
                got_any = True

                if msg.session_resumption_update and msg.session_resumption_update.new_handle:
                    self._resume_handle = msg.session_resumption_update.new_handle

                if msg.go_away is not None:
                    raise _ReconnectRequested()

                content = msg.server_content
                if content is None:
                    continue

                if content.interrupted:
                    await self._on_interrupted()

                if content.model_turn and content.model_turn.parts:
                    for part in content.model_turn.parts:
                        if part.inline_data and part.inline_data.data:
                            await self._on_audio(part.inline_data.data)

                if content.input_transcription and content.input_transcription.text:
                    log.debug("%s caller: %s", self._tag, content.input_transcription.text)
                if content.output_transcription and content.output_transcription.text:
                    log.debug("%s agent: %s", self._tag, content.output_transcription.text)

            # Guard against a silently closed iterator turning this into a busy loop.
            empty_passes = 0 if got_any else empty_passes + 1
            if empty_passes >= 20:
                raise ConnectionError("Gemini receive stream ended without data")
            await asyncio.sleep(0 if got_any else 0.05)
