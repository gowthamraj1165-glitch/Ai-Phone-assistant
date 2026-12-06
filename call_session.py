"""One phone call: speaks Twilio's Media Streams protocol on one side and Gemini Live on the other.

Twilio -> us   : {"event": "connected" | "start" | "media" | "mark" | "dtmf" | "stop", ...}
us -> Twilio   : {"event": "media", "streamSid", "media": {"payload": <b64 mulaw>}}
                 {"event": "clear", "streamSid"}   (flushes Twilio's playback buffer = barge-in)
"""
from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging

from fastapi import WebSocket, WebSocketDisconnect
from starlette.websockets import WebSocketState

from .audio import GeminiToTwilio, TwilioToGemini
from .config import Settings
from .gemini_bridge import GeminiLiveBridge
from .security import verify_stream_token

log = logging.getLogger(__name__)

START_TIMEOUT_SECONDS = 10
WS_POLICY_VIOLATION = 1008


class CallSession:
    def __init__(self, ws: WebSocket, settings: Settings) -> None:
        self._ws = ws
        self._settings = settings
        self._send_lock = asyncio.Lock()
        self._inbound_audio = TwilioToGemini()
        self._outbound_audio = GeminiToTwilio()
        self._stream_sid: str | None = None
        self._call_sid = "-"
        self._bridge: GeminiLiveBridge | None = None
        self._tasks: list[asyncio.Task] = []

    # ------------------------------------------------------------------ main loop
    async def run(self) -> None:
        try:
            if not await self._await_start():
                return
            while True:
                msg = json.loads(await self._ws.receive_text())
                event = msg.get("event")
                if event == "media":
                    self._on_media(msg)
                elif event == "stop":
                    log.info("[%s] Twilio stream stopped", self._call_sid)
                    return
                elif event == "dtmf":
                    log.info("[%s] DTMF: %s", self._call_sid, msg.get("dtmf", {}).get("digit"))
                elif event == "mark":
                    log.debug("[%s] mark: %s", self._call_sid, msg.get("mark", {}).get("name"))
        except WebSocketDisconnect:
            log.info("[%s] Twilio websocket disconnected", self._call_sid)
        except Exception:
            log.exception("[%s] call session error", self._call_sid)
        finally:
            await self._shutdown()

    async def _await_start(self) -> bool:
        """Consume 'connected', then authenticate and initialise on 'start'."""
        try:
            async with asyncio.timeout(START_TIMEOUT_SECONDS):
                while True:
                    msg = json.loads(await self._ws.receive_text())
                    if msg.get("event") == "start":
                        break
        except TimeoutError:
            log.warning("Twilio never sent 'start'; closing")
            await self._close_ws(WS_POLICY_VIOLATION)
            return False

        start = msg["start"]
        self._call_sid = start.get("callSid", "-")
        self._stream_sid = start.get("streamSid")
        token = (start.get("customParameters") or {}).get("token")

        if not verify_stream_token(self._settings.token_signing_key, self._call_sid, token):
            log.warning("[%s] invalid or expired stream token; rejecting", self._call_sid)
            await self._close_ws(WS_POLICY_VIOLATION)
            return False

        fmt = start.get("mediaFormat", {})
        if fmt.get("encoding") != "audio/x-mulaw" or fmt.get("sampleRate") != 8000:
            log.warning("[%s] unexpected media format %s", self._call_sid, fmt)

        log.info("[%s] stream started (streamSid=%s)", self._call_sid, self._stream_sid)

        self._bridge = GeminiLiveBridge(
            self._settings, self._send_audio_to_twilio, self._on_interrupted, call_sid=self._call_sid
        )
        bridge_task = asyncio.create_task(self._bridge.run(), name=f"bridge-{self._call_sid}")
        bridge_task.add_done_callback(self._on_bridge_done)
        watchdog = asyncio.create_task(self._watchdog(), name=f"watchdog-{self._call_sid}")
        self._tasks += [bridge_task, watchdog]
        return True

    # ------------------------------------------------------------------ Twilio -> Gemini
    def _on_media(self, msg: dict) -> None:
        if self._bridge is None:
            return
        media = msg.get("media", {})
        if media.get("track", "inbound") != "inbound":
            return
        payload = media.get("payload")
        if payload:
            self._bridge.push_audio(self._inbound_audio.convert(base64.b64decode(payload)))

    # ------------------------------------------------------------------ Gemini -> Twilio
    async def _send_audio_to_twilio(self, pcm24k: bytes) -> None:
        mulaw = self._outbound_audio.convert(pcm24k)
        if mulaw:
            await self._send_json(
                {
                    "event": "media",
                    "streamSid": self._stream_sid,
                    "media": {"payload": base64.b64encode(mulaw).decode()},
                }
            )

    async def _on_interrupted(self) -> None:
        """Caller barged in: drop queued agent audio on Twilio's side and reset our resampler."""
        log.debug("[%s] barge-in: clearing Twilio playback", self._call_sid)
        self._outbound_audio.reset()
        await self._send_json({"event": "clear", "streamSid": self._stream_sid})

    async def _send_json(self, payload: dict) -> None:
        if self._ws.client_state != WebSocketState.CONNECTED:
            return
        async with self._send_lock:
            with contextlib.suppress(RuntimeError, WebSocketDisconnect):
                await self._ws.send_text(json.dumps(payload))

    # ------------------------------------------------------------------ lifecycle
    def _on_bridge_done(self, task: asyncio.Task) -> None:
        if task.cancelled():
            return
        if (exc := task.exception()) is not None:
            log.error("[%s] Gemini bridge failed permanently: %s", self._call_sid, exc)
            asyncio.get_running_loop().create_task(self._close_ws(1011))

    async def _watchdog(self) -> None:
        await asyncio.sleep(self._settings.max_call_seconds)
        log.warning("[%s] max call duration reached; ending call", self._call_sid)
        await self._close_ws(1000)

    async def _close_ws(self, code: int) -> None:
        with contextlib.suppress(Exception):
            if self._ws.client_state == WebSocketState.CONNECTED:
                await self._ws.close(code=code)

    async def _shutdown(self) -> None:
        if self._bridge:
            self._bridge.close()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self._close_ws(1000)
        log.info("[%s] call session cleaned up", self._call_sid)
