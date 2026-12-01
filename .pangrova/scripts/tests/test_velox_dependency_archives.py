"""Exercise the actual pinned Velox archive patch with real HTTPS and tar."""

import gzip
import http.server
import io
import os
from pathlib import Path
import ssl
import subprocess
import tarfile
import tempfile
import threading
import unittest


ROOT = Path(__file__).resolve().parents[3]
PATCH = ROOT / 'pangrova-worker-native/patches/velox-verified-dependency-archives.patch'
RELEASE = 'https://github.com/protocolbuffers/protobuf/releases/download/v21.8/protobuf-all-21.8.tar.gz'


def source_archive():
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode='w:gz') as archive:
        payload = b'ordinary source fixture\n'
        member = tarfile.TarInfo('protobuf-21.8/source.txt')
        member.size = len(payload)
        archive.addfile(member, io.BytesIO(payload))
    return output.getvalue()


class VeloxDependencyArchivesTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.deps = self.directory / 'deps'
        self.deps.mkdir()
        self.requests = []
        self.responses = []
        # Reconstruct the unchanged before-image of this compact upstream hunk,
        # then apply the checked-in production patch with git apply.
        scripts = self.directory / 'scripts'
        scripts.mkdir()
        hunk = PATCH.read_text().splitlines()[4:]
        old = '\n'.join(line[1:] for line in hunk if line[:1] in (' ', '-'))
        helper = scripts / 'setup-helper-functions.sh'
        helper.write_text('function wget_and_untar {\n'
                          '  local URL=$1\n  local DIR=$2\n'
                          '  if [[ "$URL" =~ ^https://github.com/([^/]+/[^/]+)/archive/(.+)\\.tar\\.gz$ ]]; then\n'
                          '    URL="https://codeload.github.com/${BASH_REMATCH[1]}/tar.gz/${BASH_REMATCH[2]}"\n'
                          + old + '\n')
        subprocess.run(['git', 'apply', str(PATCH)], cwd=self.directory, check=True)
        subprocess.run(['git', 'apply', '--reverse', '--check', str(PATCH)],
                       cwd=self.directory, check=True)
        self.helper = helper
        cert = self.directory / 'cert.pem'
        key = self.directory / 'key.pem'
        subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
                        '-days', '1', '-subj', '/CN=github.com', '-addext',
                        'subjectAltName=DNS:github.com,DNS:codeload.github.com',
                        '-keyout', str(key), '-out', str(cert)],
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        test = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                test.requests.append((self.path, self.headers.get('Cache-Control')))
                status, body = test.responses.pop(0) if test.responses else (500, b'unexpected')
                self.send_response(status)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        self.addCleanup(server.server_close)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        port = server.server_port
        self.curl_options = (f'--noproxy * --cacert {cert} '
                             f'--connect-to github.com:443:127.0.0.1:{port} '
                             f'--connect-to codeload.github.com:443:127.0.0.1:{port}')

    def execute(self, url=RELEASE, replace=False):
        script = ('set -e\nsource "$1"\n'
                  'prompt() { [[ "$REPLACE" == true ]]; }\n'
                  'sleep() { :; }\n'
                  'wget_and_untar "$2" protobuf\n')
        # CURL_OPTIONS intentionally follows Velox's conventional word splitting.
        # Disable pathname globbing so the local fixture's literal * stays literal.
        return subprocess.run(['bash', '-f', '-c', script, 'test', str(self.helper), url],
                              env={**os.environ, 'DEPENDENCY_DIR': str(self.deps),
                                   'CURL_OPTIONS': self.curl_options,
                                   'SUDO': '', 'REPLACE': str(replace).lower()},
                              capture_output=True, text=True)

    def assert_complete(self):
        destination = self.deps / 'protobuf'
        self.assertEqual((destination / 'source.txt').read_bytes(), b'ordinary source fixture\n')
        self.assertTrue((destination / '.pangrova-archive-complete').is_file())
        self.assertEqual(list(self.deps.glob('.protobuf.*')), [])

    def test_bootstrap_applies_patch_and_container_stages_it_before_build(self):
        script = (ROOT / 'pangrova-worker-native/bin/setup-native-build-env.sh').read_text()
        docker = (ROOT / 'deploy/docker/Dockerfile.native-build').read_text()
        name = PATCH.name
        self.assertLess(script.index('local archive_patch='), script.index(name))
        self.assertLess(script.index(name), script.index('./scripts/setup-ubuntu.sh'))
        self.assertIn('git apply --reverse --check "$verified_archive_patch"', script)
        self.assertIn('git apply --check "$verified_archive_patch"', script)
        copy = f'COPY pangrova-worker-native/patches/{name} /workspace/pangrova-worker-native/patches/{name}'
        self.assertIn(copy, docker)
        self.assertLess(docker.index(copy), docker.index('PANGROVA_NATIVE_BUILD_PHASE=velox'))

    def test_fresh_release_redirect_and_archive_validation(self):
        self.responses = [(403, b'expired'), (200, b'x' * 431), (200, source_archive())]
        execution = self.execute()
        self.assertEqual(execution.returncode, 0, execution.stderr)
        self.assert_complete()
        urls = [url for url, _ in self.requests]
        self.assertEqual(len(set(urls)), 3)
        self.assertTrue(all(url.startswith('/protocolbuffers/protobuf/releases/download/v21.8/'
                                           'protobuf-all-21.8.tar.gz?pangrova_download=') for url in urls))
        self.assertTrue(all(control == 'no-cache' for _, control in self.requests))
        self.assertEqual(self.execute().returncode, 0)
        self.assertEqual(len(self.requests), 3)

    def test_invalid_cache_is_repaired_and_failed_refresh_preserves_complete_tree(self):
        destination = self.deps / 'protobuf'
        destination.mkdir()
        (destination / 'protobuf.tar.gz').write_bytes(b'not gzip')
        self.responses = [(200, source_archive())]
        self.assertEqual(self.execute().returncode, 0)
        self.assert_complete()
        self.responses = [(200, gzip.compress(b'not a tar file'))] * 3
        self.assertNotEqual(self.execute(replace=True).returncode, 0)
        self.assert_complete()
        self.assertEqual(len(self.requests), 4)

    def test_failure_never_publishes_partial_source_directory(self):
        self.responses = [(200, b'x' * 431)] * 3
        self.assertNotEqual(self.execute().returncode, 0)
        self.assertFalse((self.deps / 'protobuf').exists())
        self.assertEqual(list(self.deps.glob('.protobuf.*')), [])
        self.assertEqual(len(self.requests), 3)

    def test_tag_archive_keeps_existing_codeload_route(self):
        self.responses = [(200, source_archive())]
        execution = self.execute('https://github.com/example/repo/archive/refs/tags/v1.tar.gz')
        self.assertEqual(execution.returncode, 0, execution.stderr)
        self.assert_complete()
        self.assertEqual(self.requests, [('/example/repo/tar.gz/refs/tags/v1', 'no-cache')])


if __name__ == '__main__':
    unittest.main()
