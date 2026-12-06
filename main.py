"""FastAPI Twilio webhook + Media Streams WebSocket server bridging to Gemini Live.

Run:  uvicorn app.main:app --host 0.0.0.0 --port 8000 --proxy-headers
"""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request, WebSocket
from fastapi.responses import JSONResponse, Response
from twilio.twiml.voice_response import Connect, VoiceResponse

from .call_session import CallSession
from .config import configure_logging, get_settings
from .security import is_valid_twilio_request, make_stream_token

log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    configure_logging(settings)
    if not settings.load_api_keys():
        raise RuntimeError("No Gemini API key found (GEMINI_API_KEY / GEMINI_API_KEYS / GEMINI_API_KEY_FILE)")
    app.state.active_calls = 0
    log.info("Starting; model=%s, max_calls=%d", settings.gemini_model, settings.max_concurrent_calls)
    yield
    log.info("Shutting down")


app = FastAPI(title="Twilio <-> Gemini Live bridge", lifespan=lifespan)


@app.get("/health")
async def health(request: Request):
    settings = get_settings()
    return {
        "status": "ok",
        "active_calls": request.app.state.active_calls,
        "capacity": settings.max_concurrent_calls,
        "gemini_keys_configured": len(settings.load_api_keys()),
    }


@app.post("/incoming-call")
async def incoming_call(request: Request) -> Response:
    """Twilio Voice webhook: validate the request, then return TwiML that opens a bidirectional stream."""
    settings = get_settings()
    form = {k: str(v) for k, v in (await request.form()).items()}

    if settings.validate_twilio_signature:
        # Must be the exact public URL Twilio called, not the internal one behind a proxy.
        url = settings.base_url + request.url.path
        if request.url.query:
            url += "?" + request.url.query
        signature = request.headers.get("X-Twilio-Signature")
        if not is_valid_twilio_request(settings.twilio_auth_token.get_secret_value(), url, form, signature):
            log.warning("Rejected webhook with invalid Twilio signature")
            raise HTTPException(status_code=403, detail="Invalid signature")

    call_sid = form.get("CallSid", "")
    response = VoiceResponse()

    if request.app.state.active_calls >= settings.max_concurrent_calls:
        log.warning("At capacity; rejecting call %s", call_sid)
        response.say("We are experiencing high call volume. Please try again shortly.")
        response.hangup()
        return Response(str(response), media_type="application/xml")

    connect = Connect()
    stream = connect.stream(url=settings.websocket_url)
    stream.parameter(
        name="token",
        value=make_stream_token(settings.token_signing_key, call_sid, settings.stream_token_ttl_seconds),
    )
    response.append(connect)
    # Reached only after the stream ends (e.g. our side closed the socket).
    response.say("Goodbye.")
    response.hangup()
    log.info("Accepted call %s from %s", call_sid, form.get("From", "unknown"))
    return Response(str(response), media_type="application/xml")


@app.websocket("/media-stream")
async def media_stream(ws: WebSocket) -> None:
    settings = get_settings()
    state = ws.app.state

    if state.active_calls >= settings.max_concurrent_calls:
        await ws.close(code=1013)  # try again later
        return

    await ws.accept()
    state.active_calls += 1
    try:
        await CallSession(ws, settings).run()
    finally:
        state.active_calls -= 1


@app.exception_handler(Exception)
async def unhandled(_: Request, exc: Exception) -> JSONResponse:
    log.exception("Unhandled error: %s", exc)
    return JSONResponse({"detail": "Internal server error"}, status_code=500)
