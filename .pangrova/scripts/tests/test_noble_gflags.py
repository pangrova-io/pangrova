"""Exercise the conditional Native APT acquisition with isolated command-line fixtures."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
INSTALL = ROOT / '.github/actions/setup-native-build/install-noble-tools.sh'
VERSION = '2.2.2-2build1'
POOL = 'pool/universe/g/gflags'
ORIGIN = 'https://security.ubuntu.com/ubuntu'
PACKAGES = ('libgflags2.2', 'libgflags-dev')


class NobleGflagsTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        self.cache = self.root / 'archives'
        (self.cache / 'partial').mkdir(parents=True)
        self.env = dict(os.environ, PATH=f'{self.bin}:{os.defpath}', FIXTURE=str(self.root))
        self.command('apt-get', '''
            echo "$*" >> "$FIXTURE/apt-calls"
            if test "$(wc -l < "$FIXTURE/apt-calls")" -eq 1; then
                cat "$FIXTURE/errors" >&2
                exit "$INITIAL_STATUS"
            fi
            exit "${SECOND_STATUS:-0}"
        ''')
        self.command('apt-config', '''printf "archives='%s/archives/'\\n" "$FIXTURE"''')
        self.command('apt-cache', '''cat "$FIXTURE/${3%:amd64}.record"''')
        self.command('curl', '''
            printf '%s\\n' "$6" >> "$FIXTURE/urls"
            cp "$FIXTURE/${6##*/}" "$5"
        ''')
        self.command('dpkg-deb', 'cat "$3"')
        if not shutil.which('sha256sum', path=os.defpath):
            self.command('sha256sum', 'exec shasum -a 256 "$@"')
        for pkg in PACKAGES:
            file = self.filename(pkg)
            content = f'{pkg}:amd64={VERSION}'.encode()
            (self.root / file).write_bytes(content)
            (self.root / (pkg + '.record')).write_text(
                f'Package: {pkg}\nArchitecture: amd64\nVersion: {VERSION}\nFilename: {POOL}/{file}\n'
                f'SHA256: {hashlib.sha256(content).hexdigest()}\n')

    def command(self, name, body):
        path = self.bin / name
        path.write_text('#!/bin/sh\nset -eu\n' + body + '\n')
        path.chmod(0o755)

    @staticmethod
    def filename(pkg):
        return f'{pkg}_{VERSION}_amd64.deb'

    def failure(self, pkg, reason='503  Service Unavailable'):
        return f'E: Failed to fetch {ORIGIN}/{POOL}/{self.filename(pkg)}  {reason} [IP: 127.0.0.1 80]'

    def install(self, errors=(), code=100, second=0):
        (self.root / 'errors').write_text(''.join(line + '\n' for line in errors))
        return subprocess.run(['bash', INSTALL, 'install', '-y', '--no-install-recommends', 'libgflags-dev'],
                              env=dict(self.env, INITIAL_STATUS=str(code), SECOND_STATUS=str(second)),
                              text=True, capture_output=True)

    def test_primary_success_does_not_access_the_mirror(self):
        self.assertEqual(self.install(code=0).returncode, 0)
        self.assertFalse((self.root / 'urls').exists())
        self.assertEqual(len((self.root / 'apt-calls').read_text().splitlines()), 1)

    def test_only_failed_archives_are_acquired_and_original_install_repeats(self):
        errors = [self.failure(PACKAGES[0], 'Connection failed'), self.failure(PACKAGES[1])]
        result = self.install(errors)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(errors[0], result.stderr)
        urls = (self.root / 'urls').read_text().splitlines()
        self.assertEqual(urls, [f'https://azure.archive.ubuntu.com/ubuntu/{POOL}/{self.filename(p)}' for p in PACKAGES])
        calls = (self.root / 'apt-calls').read_text().splitlines()
        self.assertEqual(calls, ['install -y --no-install-recommends libgflags-dev'] * 2)

    def test_unrelated_failures_and_integrity_errors_preserve_initial_status(self):
        for error in [self.failure('libssl-dev'), self.failure(PACKAGES[0], 'Hash Sum mismatch'),
                      self.failure(PACKAGES[0]).replace('security.ubuntu.com', 'example.invalid'),
                      'E: Unmet dependencies']:
            with self.subTest(error=error):
                (self.root / 'apt-calls').unlink(missing_ok=True)
                self.assertEqual(self.install([self.failure(PACKAGES[1]), error]).returncode, 100)
                self.assertFalse((self.root / 'urls').exists())

    def test_substituted_bytes_leave_the_apt_cache_untouched(self):
        (self.root / self.filename(PACKAGES[1])).write_bytes(b'different')
        self.assertNotEqual(self.install([self.failure(p) for p in PACKAGES]).returncode, 0)
        self.assertFalse(list(self.cache.glob('*.deb')))
        self.assertEqual(len((self.root / 'apt-calls').read_text().splitlines()), 1)

    def test_hash_matching_package_with_wrong_architecture_is_rejected(self):
        package = PACKAGES[0]
        wrong = f'{package}:arm64={VERSION}'.encode()
        (self.root / self.filename(package)).write_bytes(wrong)
        record = self.root / (package + '.record')
        record.write_text(record.read_text().split('SHA256:')[0] + 'SHA256: ' + hashlib.sha256(wrong).hexdigest() + '\n')
        result = self.install([self.failure(package)])
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Unexpected archive identity', result.stderr)
        self.assertFalse(list(self.cache.glob('*.deb')))

    def test_changed_candidate_is_rejected_before_acquisition(self):
        record = self.root / (PACKAGES[0] + '.record')
        record.write_text(record.read_text().replace(VERSION, '9.0'))
        self.assertNotEqual(self.install([self.failure(PACKAGES[0])]).returncode, 0)
        self.assertFalse((self.root / 'urls').exists())

    def test_final_install_failure_and_unaffected_package_are_preserved(self):
        self.assertEqual(self.install([self.failure(PACKAGES[0])], second=42).returncode, 42)
        self.assertTrue((self.cache / self.filename(PACKAGES[0])).exists())
        self.assertFalse((self.cache / self.filename(PACKAGES[1])).exists())
