"""Local contract tests for the isolated Native dependency cache experiment."""
import importlib.util
from pathlib import Path
from tempfile import TemporaryDirectory
from contextlib import redirect_stdout
from io import StringIO
import unittest


source = Path(__file__).with_name("validate-native-cache-pair.py")
spec = importlib.util.spec_from_file_location("cache_evidence", source)
evidence = importlib.util.module_from_spec(spec)
spec.loader.exec_module(evidence)


class TestCacheEvidence(unittest.TestCase):
    def setUp(self):
        self.commands = {name: f"[builder {i}/20] RUN {fragment.removeprefix('RUN ')}"
                         for i, (name, fragment) in enumerate(evidence.LAYERS.items(), 1)}
        self.commands["output"] = f"[builder 20/20] RUN cmake -B {evidence.TERMINAL}"
        self.cold = dict.fromkeys(self.commands.values(), "DONE 35.2s")

    def test_pair_accepts_full_and_lazy_terminal_hit(self):
        with redirect_stdout(StringIO()):
            evidence.validate(self.cold, dict.fromkeys(self.cold, "CACHED"))
            evidence.validate(self.cold, {self.commands["output"]: "CACHED"})

    def test_pair_requires_fresh_cold_and_identical_warm_terminal(self):
        fake_cold = dict.fromkeys(self.cold, "CACHED")
        for cold, warm in ((self.cold, self.cold), (fake_cold, fake_cold),
                           (self.cold, {self.commands["output"] + " changed": "CACHED"}),
                           (self.cold, {self.commands["static-system"]: "CACHED"})):
            with self.subTest(warm=warm), self.assertRaises(ValueError):
                evidence.validate(cold, warm)

    def test_real_log_parser_ignores_progress_output(self):
        with TemporaryDirectory() as directory:
            text = Path(directory) / "plain.log"
            text.write_text(f'#8 {self.commands["velox"]}\n#8 4.3 compiling\n#8 DONE 7.8s\n')
            self.assertEqual({self.commands["velox"]: "DONE 7.8s"}, evidence.completed_steps(text))

    def test_invalidation_requires_prefix_hit_and_fresh_velox(self):
        db = self.commands["system-protobuf-grpc"]
        static = self.commands["static-system"]
        velox = self.commands["velox"]
        prefix = {k: self.cold[k] for k in (db, static)}
        good = {db: "CACHED", static: "CACHED", velox: "DONE 200.1s"}
        with redirect_stdout(StringIO()):
            evidence.validate_change(prefix, good)
            evidence.validate_change(prefix, {static: "CACHED", velox: "DONE 200.1s"})
        for bad in ({**good, db: "DONE 9.0s"}, {**good, static: "DONE 9.0s"},
                    {**good, velox: "CACHED"}, {db: "CACHED", velox: "DONE 32.0s"},
                    {db: "CACHED", static: "CACHED"}):
            with self.subTest(bad=bad), redirect_stdout(StringIO()), self.assertRaises(ValueError):
                evidence.validate_change(prefix, bad)
        with redirect_stdout(StringIO()), self.assertRaises(ValueError):
            evidence.validate_change({**prefix, velox: "DONE 12.3s"}, good)


if __name__ == "__main__":
    unittest.main()
