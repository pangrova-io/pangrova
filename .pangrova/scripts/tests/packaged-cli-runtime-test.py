#!/usr/bin/env python3
"""Check a real Maven CLI exec JAR, not the test classpath.

After the CLI Maven package build:
    python3 .pangrova/scripts/tests/packaged-cli-runtime-test.py \
        pangrova-client/pangrova-client-cli/target/pangrova-client-cli-*-exec.jar
"""
import argparse
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import threading
from zipfile import ZipFile


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def verify_runtime(jar):
    require(jar.is_file(), f"Missing packaged CLI executable: {jar}")
    with ZipFile(jar) as archive:
        required = {
            "org/apache/arrow/flight/FlightClient.class",
            "org/apache/arrow/vector/VectorSchemaRoot.class",
            "org/apache/arrow/memory/BufferAllocator.class",
        }
        missing = required - set(archive.namelist())
        require(not missing, f"Packaged CLI is missing required Arrow runtime classes: {sorted(missing)}")

    defaults = {"catalog": "warehouse", "schema": "sales", "timezone": "UTC", "locale": "zh-CN"}
    expiry = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(timespec="seconds")
    receipt = {"session_id": "12345678-1234-1234-1234-123456789abc", "revision": 0,
               "properties": defaults, "expires_at": expiry.replace("+00:00", "Z")}
    requests = []

    class Peer(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.command, self.path, self.headers.get("Idempotency-Key"), body))
            payload = json.dumps(receipt).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with ThreadingHTTPServer(("127.0.0.1", 0), Peer) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            home = os.environ.get("JAVA_HOME")
            java = str(Path(home) / "bin/java") if home else "java"
            # Use the same ordinary JVM options as bin/pangrova-cli.sh.
            command = [java, "-Xms256m", "-Xmx512m", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                       "-jar", str(jar.resolve()), "--host", "127.0.0.1", "--port", str(server.server_port),
                       "--sql-session-action", "open", "--sql-session-lifetime-ms", "300000",
                       "--idempotency-key", "packaged-cli-runtime", "--catalog", "warehouse",
                       "--schema", "sales", "--timezone", "UTC", "--locale", "zh-CN"]
            run = subprocess.run(command, input="", text=True, capture_output=True, timeout=30)
            require(run.returncode == 0,
                    f"Packaged CLI failed (exit {run.returncode}): {run.stderr}")
            require(json.loads(run.stdout) == receipt, "Packaged CLI returned a different session receipt")
            expected = [("POST", "/v1/sql-sessions", "packaged-cli-runtime",
                         {"properties": defaults, "lifetime_ms": 300000})]
            require(requests == expected, "Packaged CLI did not send exactly one expected session request")
        finally:
            server.shutdown()
            thread.join()
    print("Packaged CLI loaded the Arrow runtime and completed one exact local SQL session request.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path)
    verify_runtime(parser.parse_args().jar)
