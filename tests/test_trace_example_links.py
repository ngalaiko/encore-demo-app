"""Check trace links emitted by the example runner."""

from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from pathlib import Path
import subprocess
from threading import Thread
import unittest
from urllib.parse import parse_qs, urlsplit


RUN = Path(__file__).resolve().parents[1] / "scripts/examples/cloud/run"
TRACE_ID = "8612b1d3ccce2340f27686f445a09ed7"


class CloudTraceLinkTest(unittest.TestCase):
    def test_service_call_links_to_otlp_trace_with_request_time_window(self):
        requests = []

        class Probe(BaseHTTPRequestHandler):
            def do_POST(self):
                requests.append((self.path, datetime.now(timezone.utc)))
                self.send_response(200)
                self.send_header("x-encore-trace-id", TRACE_ID)
                self.end_headers()

            def log_message(self, *_):
                pass

        with HTTPServer(("127.0.0.1", 0), Probe) as server:
            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                url = subprocess.check_output(
                    [str(RUN), "service-to-service-cross-container"],
                    env=dict(os.environ, TRACE_API_URL=f"http://127.0.0.1:{server.server_port}",
                             TRACE_ENV="staging", TRACE_URL_TEMPLATE=""),
                    text=True, timeout=5,
                ).strip()
            finally:
                server.shutdown()
                thread.join()

        [(path, requested_at)] = requests
        self.assertEqual(path, "/webhooks/payment/remote-check")
        link = urlsplit(url)
        self.assertEqual(link.netloc, "app.encore.dev")
        self.assertEqual(link.path, f"/encore-demo-app-7bm2/envs/staging/traces/otlp/{TRACE_ID}")
        query = parse_qs(link.query)
        start, end = [datetime.fromisoformat(query[key][0].replace("Z", "+00:00"))
                      for key in ("start", "end")]
        self.assertLess(start, requested_at)
        self.assertLess(requested_at, end)
        self.assertLess((end - start).total_seconds(), 3600)


if __name__ == "__main__":
    unittest.main()
