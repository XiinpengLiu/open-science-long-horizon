"""Loopback-only controller API for the desktop (plan 8). Reads work without the worker; writes carry a
command_id and expected_revision so a double click is a no-op. Bearer token required; binds 127.0.0.1 only."""
from __future__ import annotations
import hmac, json, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from campaign.store import CampaignStore, StoreError, RevisionConflictError

def make_server(store: CampaignStore, token: str, port: int = 0) -> ThreadingHTTPServer:
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):  # no request logging: paths can carry campaign ids
            pass

        def _send(self, code: int, body: dict):
            data = json.dumps(body, default=str).encode()
            self.send_response(code); self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data))); self.end_headers(); self.wfile.write(data)

        def _authed(self) -> bool:
            got = self.headers.get("Authorization", "")
            if hmac.compare_digest(got, f"Bearer {token}"):
                return True
            self._send(401, {"ok": False, "error": "unauthorized"}); return False

        def do_GET(self):
            if not self._authed():
                return
            parts = [p for p in self.path.split("?")[0].split("/") if p]
            try:
                if parts == ["campaigns"]:
                    return self._send(200, {"ok": True, "campaigns": store.list_campaigns()})
                if len(parts) == 3 and parts[0] == "campaigns" and parts[2] == "export":
                    return self._send(200, {"ok": True, "campaign": store.export_campaign(parts[1])})
            except StoreError as e:
                return self._send(404, {"ok": False, "error": str(e)})
            self._send(404, {"ok": False, "error": "not found"})

        def do_POST(self):
            if not self._authed():
                return
            n = int(self.headers.get("Content-Length") or 0)
            try:
                body = json.loads(self.rfile.read(n) or b"{}")
            except ValueError:
                return self._send(400, {"ok": False, "error": "bad json"})
            parts = [p for p in self.path.split("/") if p]
            if len(parts) == 3 and parts[0] == "campaigns" and parts[2] == "approve":
                try:
                    r = store.record_approval(parts[1], action_id=body["action_id"], scope_hash=body["scope_hash"],
                                              actor="desktop", expires_at=int(body["expires_at"]),
                                              expected_revision=int(body["expected_revision"]),
                                              event_key=f"approve:{body['command_id']}")
                    return self._send(200, {"ok": True, "idempotent": r.idempotent})
                except KeyError as e:
                    return self._send(400, {"ok": False, "error": f"missing {e}"})
                except RevisionConflictError as e:
                    return self._send(409, {"ok": False, "error": str(e)})
                except StoreError as e:
                    return self._send(400, {"ok": False, "error": str(e)})
            self._send(404, {"ok": False, "error": "not found"})

    return _LoopbackServer(("127.0.0.1", port), H)


class _LoopbackServer(ThreadingHTTPServer):
    def server_bind(self):
        # HTTPServer.server_bind calls socket.getfqdn(), a reverse DNS lookup that can stall ~30 s; loopback needs none
        import socketserver
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = "127.0.0.1", self.server_address[1]

def serve_in_thread(srv: ThreadingHTTPServer) -> threading.Thread:
    t = threading.Thread(target=srv.serve_forever, daemon=True); t.start(); return t
