"""Fixture-only named factory loaded by actual local Ray worker processes."""
import os

from pangrova import Client


def connect():
    # The hosted test provisions only loopback endpoints and its own public
    # test certificate and test token. No live credentials are serialized.
    cert = os.environ["PANGROVA_RAY_TEST_CERT"]
    return Client(os.environ["PANGROVA_RAY_TEST_ENDPOINT"], token="framework-token",
                  ca_file=cert, flight_ca_file=cert, timeout=30)
