import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent


class FullSdkContract(unittest.TestCase):
    def test_actual_command_guard(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "commands"
            for flags, allowed in (("-march=x86-64-v3 -mtune=generic", True), ("-march=native", False),
                                   ("-march=skylake-avx512", False), ("-mavx512f", False),
                                   ("-mavxvnni", False), ("-mavx10.1", False), ("-mgfni", False),
                                   ("-msha", False), ("-mavx2 -mfma -mf16c -mbmi2", True),
                                   ("-mtune=skylake", False), ("-C target-cpu=native", False),
                                   ("-march=x86-64-v4", False)):
                path.write_text(f"/usr/bin/g++-13 {flags} -c fixture.cc\n")
                result = subprocess.run([sys.executable, HERE / "verify-x86-commands.py", path], capture_output=True)
                self.assertEqual(result.returncode == 0, allowed, flags)
            path.write_text('123 execve("/usr/bin/g++-13", ["g++-13", "-march=native"], 0x1) = 0\n')
            self.assertNotEqual(subprocess.run([sys.executable, HERE / "verify-x86-commands.py", path,
                                                "--execve"], capture_output=True).returncode, 0)
            path.write_text('123 execve("/usr/bin/g++-13", ["g++-13", "-march=x86-64-v3"], 0x1) = 0\n')
            self.assertEqual(subprocess.run([sys.executable, HERE / "verify-x86-commands.py", path,
                                             "--execve"], capture_output=True).returncode, 0)

    def test_original_fixture_mounts_and_cleanup(self):
        spec = importlib.util.spec_from_file_location("ctest_container", HERE / "ctest-container.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with (tempfile.TemporaryDirectory(dir="/tmp", prefix="pgf-") as broker,
              tempfile.TemporaryDirectory(dir="/tmp") as tls, tempfile.TemporaryDirectory() as ws):
            endpoint = Path(broker) / "s"
            ca = Path(tls) / "ca.pem"
            ca.write_text("fixture only")
            env = {"GITHUB_WORKSPACE": ws, "PANGROVA_PORTABLE_SDK_IMAGE": "sha256:" + "a" * 64,
                   "PANGROVA_LANCE_FIXTURE_SOCKET": str(endpoint), "PANGROVA_LANCE_FIXTURE_NONCE": "b" * 64,
                   "PANGROVA_NATIVE_S3_CA_BUNDLE": str(ca), "PANGROVA_NATIVE_TEST_ARTIFACT_S3": "https://127.0.0.1:1234"}
            argv = ["ctest", "--test-dir", str(Path(ws) / "pangrova-velox/build"), "--output-on-failure"]
            with (patch.dict(os.environ, env), patch.object(sys, "argv", argv),
                  patch.object(Path, "is_socket", return_value=True),
                  patch.object(module.signal, "signal"), patch.object(module.subprocess, "call", return_value=7) as call,
                  patch.object(module.subprocess, "run") as cleanup):
                self.assertEqual(module.main(), 7)
                command = call.call_args.args[0]
                self.assertIn("--network", command)
                self.assertIn(f"type=bind,src={broker},dst={broker},readonly", command)
                self.assertIn(f"type=bind,src={ca},dst={ca},readonly", command)
                self.assertNotIn("/var/run/docker.sock", " ".join(command))
                self.assertNotIn("b" * 64, command)  # nonce is environment only
                self.assertIn("/workspace/pangrova-velox/build", command)
                self.assertEqual(cleanup.call_args.args[0][:3], ["docker", "rm", "-f"])
                with patch.dict(os.environ, {"PANGROVA_NATIVE_TEST_ARTIFACT_S3": "https://example.org:443"}):
                    with self.assertRaises(SystemExit):
                        module.main()
                with patch.object(Path, "is_socket", return_value=False):
                    with self.assertRaises(SystemExit):
                        module.main()
                self.assertEqual(call.call_count, 1)


if __name__ == "__main__":
    unittest.main()
