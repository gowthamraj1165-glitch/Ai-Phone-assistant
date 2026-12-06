# Twilio <-> Gemini Live voice bridge (FastAPI)

Phone call -> Twilio Media Streams (WebSocket) -> this server -> Gemini Live API -> audio back to the caller.

## Flow
1. Twilio POSTs `/incoming-call`. The request signature is validated and TwiML with `<Connect><Stream>` is returned,
   carrying a short-lived HMAC token as a stream parameter.
2. Twilio opens `wss://<host>/media-stream`. On the `start` event the token is verified (unauthenticated sockets are closed).
3. Inbound audio: mu-law 8 kHz -> PCM16 16 kHz -> Gemini. Outbound: Gemini PCM16 24 kHz -> mu-law 8 kHz -> Twilio.
4. When the caller interrupts, Gemini signals `interrupted`; we send Twilio a `clear` event so the agent stops talking immediately.

## Run
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill in values
uvicorn app.main:app --port 8000 --proxy-headers
ngrok http 8000        # set PUBLIC_BASE_URL to the https URL
```
In the Twilio console, set the number's Voice webhook to `POST https://<host>/incoming-call`.

## Secrets and resilience
- Keys come from env, `.env`, or a mounted secret file (`GEMINI_API_KEY_FILE`, re-read on every reconnect so rotation needs no restart).
- `GEMINI_API_KEYS=a,b` gives automatic failover to the next key after a failed connection.
- Log output is scrubbed of all configured secret values.
- Gemini sessions use resumption handles, sliding-window context compression, GoAway handling, and exponential-backoff reconnects.
- Limits: `MAX_CONCURRENT_CALLS`, `MAX_CALL_SECONDS`, bounded audio queue (drops oldest audio rather than adding latency).

## Notes
- Run one uvicorn worker per container; scale out with more containers behind a load balancer that supports WebSockets.
- Python 3.13+ needs `audioop-lts` (already in requirements).
- The default model is a preview; check the Gemini docs for the current Live model name and set `GEMINI_MODEL`.
