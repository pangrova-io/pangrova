"""Fixture-only named factory loaded by actual local Ray and Daft runner worker processes."""
import os

from pangrova import Client


def connect():
    # The hosted test provisions only loopback endpoints and its own public
    # test certificate and test token. No live credentials are serialized.
    driver_pid = os.environ.get("PANGROVA_ECOSYSTEM_DRIVER_PID")
    if driver_pid is not None and int(driver_pid) == os.getpid():
        raise RuntimeError("Expected worker-local fixture factory, not the qualification driver")
    cert = os.environ["PANGROVA_ECOSYSTEM_TEST_CERT"]
    return Client(os.environ["PANGROVA_ECOSYSTEM_TEST_ENDPOINT"], token="framework-token",
                  ca_file=cert, flight_ca_file=cert, timeout=30)
