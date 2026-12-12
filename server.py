#!/usr/bin/env python3
import json, os
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

BASE = os.environ.get("DATA_DIR", os.path.dirname(os.path.abspath(__file__)))
os.makedirs(BASE, exist_ok=True)
RAW = os.path.join(BASE, "raw_events.jsonl")
INB = os.path.join(BASE, "inbound_text_dms.jsonl")
VERIFY_TOKEN = os.environ.get("META_VERIFY_TOKEN") or os.environ.get("VERIFY_TOKEN") or "reset-dm-verify-2026"
TZ = timezone(timedelta(hours=8))

def now():
    return datetime.now(TZ).isoformat(timespec="seconds")

def append(path, obj):
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")

def process(payload):
    saved = 0
    if not isinstance(payload, dict):
        return 0
    for entry in payload.get("entry") or []:
        if not isinstance(entry, dict):
            continue
        events = list(entry.get("messaging") or [])
        # Algunas entregas usan changes[]; se ignoran si no traen mensaje de texto
        for ev in events:
            if not isinstance(ev, dict):
                continue
            msg = ev.get("message")
            if not isinstance(msg, dict):
                continue
            if msg.get("is_echo") is True or msg.get("is_deleted") is True:
                continue
            text = msg.get("text")
            if not isinstance(text, str) or not text.strip():
                continue
            append(INB, {
                "timestamp": now(),
                "event_timestamp": ev.get("timestamp"),
                "sender_id": (ev.get("sender") or {}).get("id"),
                "recipient_id": (ev.get("recipient") or {}).get("id"),
                "mid": msg.get("mid"),
                "text": text,
            })
            saved += 1
    return saved

class H(BaseHTTPRequestHandler):
    server_version = "reset-dm-webhook/1.0"

    def _send(self, code, body):
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        u = urlparse(self.path)
        if u.path == "/health":
            return self._send(200, "ok")
        if u.path.rstrip("/") == "/webhook":
            q = parse_qs(u.query)
            mode = (q.get("hub.mode") or [""])[0]
            token = (q.get("hub.verify_token") or [""])[0]
            challenge = (q.get("hub.challenge") or [""])[0]
            if mode == "subscribe" and token == VERIFY_TOKEN:
                return self._send(200, challenge)
            return self._send(403, "Forbidden")
        return self._send(404, "Not found")

    def do_POST(self):
        u = urlparse(self.path)
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n > 0 else b""
        if u.path.rstrip("/") != "/webhook":
            return self._send(404, "Not found")
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else None
        except Exception:
            payload = None
        append(RAW, {"received_at": now(), "payload": payload if payload is not None else raw.decode("utf-8", "replace")})
        try:
            k = process(payload)
            print(now(), "POST /webhook guardados:", k, flush=True)
        except Exception as e:
            print(now(), "ERROR procesando:", repr(e), flush=True)
        return self._send(200, "EVENT_RECEIVED")

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8787"))
    srv = ThreadingHTTPServer(("0.0.0.0", port), H)
    print(now(), f"listening on 0.0.0.0:{port}", flush=True)
    srv.serve_forever()
