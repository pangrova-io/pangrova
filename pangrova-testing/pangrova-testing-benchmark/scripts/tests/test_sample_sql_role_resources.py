import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch


SCRIPTS = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "sample_sql_role_resources", SCRIPTS / "sample_sql_role_resources.py")
sampler = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sampler)


class RoleSamplingTest(unittest.TestCase):
    def test_role_targets_require_exact_process_log_names(self):
        text = "\n".join([
            "event=local_process_spawn role=coordinator pid=101 manifest=x",
            "event=local_process_spawn role=local-worker-1 pid=102 manifest=x",
            "event=local_process_spawn role=local-worker-2 pid=103 manifest=x",
            "event=local_process_spawn role=cli pid=104 manifest=x",
            "event=local_process_spawn role=coordinator pid=not-a-pid manifest=x",
        ])
        self.assertEqual(sampler.role_targets(text), [
            ("coordinator", "101"),
            ("local-worker-1", "102"),
            ("local-worker-2", "103"),
        ])

    def test_recording_name_is_stable_and_role_scoped(self):
        self.assertEqual(
            sampler.recording_name("candidate-1", "local-worker-2", 103),
            "pangrova-candidate-1-local-worker-2-103")

    def test_jfr_start_dump_and_stop_use_explicit_non_shell_commands(self):
        completed = type("Completed", (), {"returncode": 0, "stdout": "ok", "stderr": ""})()
        with patch.object(sampler.subprocess, "run", return_value=completed) as run:
            sampler.run_jfr(Path("/jdk/bin/jcmd"), 101, "start", "recording", Path("/tmp/a.jfr"))
            self.assertEqual(run.call_args.args[0], [
                "/jdk/bin/jcmd", "101", "JFR.start", "name=recording",
                "filename=/tmp/a.jfr", "settings=profile", "dumponexit=true"])
            self.assertEqual(run.call_args.kwargs["timeout"], 15)
            self.assertFalse(run.call_args.kwargs["check"])

            sampler.run_jfr(Path("/jdk/bin/jcmd"), 101, "dump", "recording", Path("/tmp/a.jfr"))
            self.assertEqual(run.call_args.args[0], [
                "/jdk/bin/jcmd", "101", "JFR.dump", "name=recording", "filename=/tmp/a.jfr"])

            sampler.run_jfr(Path("/jdk/bin/jcmd"), 101, "stop", "recording")
            self.assertEqual(run.call_args.args[0], [
                "/jdk/bin/jcmd", "101", "JFR.stop", "name=recording"])


if __name__ == "__main__":
    unittest.main()
