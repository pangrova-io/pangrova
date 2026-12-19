"""Compare the installed client to the build manifest of the running Coordinator."""
import os
import sys
from unittest import TestCase

from pangrova import Client


def main(version):
    with Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=30,
                username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"]) as client:
        info = client.server_info()
    check = TestCase()
    check.assertEqual(info["server_name"], "Pangrova")
    check.assertEqual(info["server_version"], version)
    check.assertEqual((info["api_version"], info["min_api_version"]), (2, 2))
    print(f"Server Python build={info['server_version']} api={info['api_version']} minimum={info['min_api_version']}")


if __name__ == "__main__":
    main(*sys.argv[1:])
