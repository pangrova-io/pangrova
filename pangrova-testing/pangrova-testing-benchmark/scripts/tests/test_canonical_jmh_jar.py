"""Exercise canonical JMH packaging without changing executable entries."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from zipfile import ZipFile, ZipInfo


PROGRAM = Path(__file__).resolve().parents[1] / "canonical-jmh-jar.py"
MANIFEST = "META-INF/MANIFEST.MF"
SERVICES = "META-INF/services/example.Service"
MEMBERS = {
    MANIFEST: b"Manifest-Version: 1.0\r\nMain-Class: example.Main\r\n\r\n",
    SERVICES: b"example.ProviderB\nexample.ProviderA\n",
    "example/Main.class": b"example.class",
}


class CanonicalJmhJarTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)

    def source(self, name, entries, year=2023):
        path = self.root / name
        with ZipFile(path, "w") as archive:
            for entry, contents in entries:
                archive.writestr(ZipInfo(entry, (year, 1, 1, 0, 0, 0)), contents)
        return path

    def run_gate(self, source, destination):
        return subprocess.run([sys.executable, str(PROGRAM), str(source), str(destination)],
                              capture_output=True, text=True, check=False)

    def test_archive_bytes_stable_and_manifest_service_contents_preserved(self):
        first = self.source("a.jar", MEMBERS.items())
        second = self.source("b.jar", reversed(list(MEMBERS.items())), year=2024)
        left, right = self.root / "left.jar", self.root / "right.jar"
        for before, after in ((first, left), (second, right)):
            result = self.run_gate(before, after)
            self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(left.read_bytes(), right.read_bytes())
        with ZipFile(left) as archive:
            self.assertEqual(archive.namelist()[0], MANIFEST)
            self.assertEqual({name: archive.read(name) for name in archive.namelist()}, MEMBERS)

    def test_invalid_archive_cannot_replace_an_existing_output(self):
        out = self.root / "output.jar"
        out.write_bytes(b"preserve")
        for extra in (("META-INF/example.SF", b"signed"), ("../outside", b"bad"),
                      ("meta-inf/manifest.mf", b"alias"), (MANIFEST, b"duplicate")):
            with self.subTest(extra=extra[0]):
                source = self.source("unsafe.jar", [*MEMBERS.items(), extra])
                self.assertNotEqual(self.run_gate(source, out).returncode, 0)
                self.assertEqual(out.read_bytes(), b"preserve")

    def test_content_differences_are_not_normalized_away(self):
        first = self.source("a.jar", MEMBERS.items())
        second = self.source("b.jar", {**MEMBERS, SERVICES: b"new.Provider\n"}.items())
        left, right = self.root / "left.jar", self.root / "right.jar"
        for before, after in ((first, left), (second, right)):
            self.assertEqual(self.run_gate(before, after).returncode, 0)
        self.assertNotEqual(left.read_bytes(), right.read_bytes())


if __name__ == "__main__":
    unittest.main()
