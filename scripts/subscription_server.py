#!/usr/bin/env python3
"""Tiny controllable subscription server for the atomic-reload verification.

The response is chosen by the contents of --mode-file so the driving shell
script can flip behavior without restarting the server or changing the URL:

  valid     -> one well-formed native Xray config (200)
  twin      -> two well-formed native Xray configs as a JSON array (200)
  error     -> HTTP 503 (simulates a subscription outage)
  malformed -> 200 with an Xray config whose outbound protocol is unsupported,
               so the exporter rejects the candidate at tunnel startup

It also counts requests and serves them on 127.0.0.1 only.
"""

import argparse
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

VALID = {
    "remarks": "sub-server",
    "outbounds": [
        {
            "protocol": "freedom",
            "tag": "sub-out",
        }
    ],
}
TWIN = [
    {"remarks": "sub-a", "outbounds": [{"protocol": "freedom", "tag": "a"}]},
    {"remarks": "sub-b", "outbounds": [{"protocol": "freedom", "tag": "b"}]},
]
MALFORMED = {"remarks": "sub-bad", "outbounds": [{"protocol": "no-such-protocol"}]}


def make_handler(mode_file):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            # Any non-subscription path is a stable local target for the
            # exporter's http health check, so the lab needs no external network.
            if self.path != "/sub":
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.end_headers()
                self.wfile.write(b"ok\n")
                return

            try:
                with open(mode_file, "r", encoding="utf-8") as handle:
                    mode = handle.read().strip()
            except OSError:
                mode = "error"

            if mode == "error":
                self.send_response(503)
                self.end_headers()
                self.wfile.write(b"outage\n")
                return

            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            if mode == "twin":
                payload = json.dumps(TWIN)
            elif mode == "malformed":
                payload = json.dumps(MALFORMED)
            else:
                payload = json.dumps(VALID)
            self.wfile.write(payload.encode("utf-8"))

        def log_message(self, *_args):
            # Keep the driving script's output readable.
            return

    return Handler


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--mode-file", required=True)
    args = parser.parse_args()
    server = HTTPServer(("127.0.0.1", args.port), make_handler(args.mode_file))
    server.serve_forever()


if __name__ == "__main__":
    main()
