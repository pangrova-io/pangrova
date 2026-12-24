import io
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from mcap_ros2.writer import Writer
from mcap.writer import CompressionType
from mcap.reader import make_reader

from test_client import coordinator
from test_multimodal_corpus_example import CorpusHttpFixture

_EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(_EXAMPLES))
try:
    from qualify_ros2_mcap import BoundedRange, qualify, derived_mcap, verify_derived
finally:
    sys.path.remove(str(_EXAMPLES))

HEADER = """
================================================================================
MSG: std_msgs/Header
builtin_interfaces/Time stamp
string frame_id
================================================================================
MSG: builtin_interfaces/Time
int32 sec
uint32 nanosec
"""
IMAGE = """std_msgs/Header header
uint32 height
uint32 width
string encoding
uint8 is_bigendian
uint32 step
uint8[] data
""" + HEADER
JOINT = """std_msgs/Header header
string[] name
float64[] position
float64[] velocity
float64[] effort
""" + HEADER
TOPICS = ("/rgb", "/depth", "/joints")


def fixture(compression=CompressionType.ZSTD, bad_depth=False, skew=0):
    stream = io.BytesIO()
    writer = Writer(stream, compression=compression)
    image = writer.register_msgdef("sensor_msgs/msg/Image", IMAGE)
    joint = writer.register_msgdef("sensor_msgs/msg/JointState", JOINT)
    for index, topic in enumerate(TOPICS):
        stamp = {"stamp": {"sec": 1+skew if index==2 else 1, "nanosec": 100*index},
                 "frame_id": "camera"}
        base = {"header": stamp}
        if index == 0:
            base.update(height=1, width=1, encoding="rgb8", is_bigendian=0, step=3, data=[1,2,3])
        elif index == 1:
            base.update(height=1, width=1, encoding="16UC1", is_bigendian=0, step=2,
                        data=[0,0] if bad_depth else [16,3])
        else:
            base.update(name=["j"], position=[0.1], velocity=[], effort=[])
        writer.write_message(topic, joint if index==2 else image, base,
                             log_time=1000+index, publish_time=1000+index, sequence=index)
    writer.finish()
    return stream.getvalue()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        data = self.server.data
        mode = self.server.mode
        start,end = map(int,self.headers["Range"].removeprefix("bytes=").split("-"))
        body = data[start:end+1]
        self.send_response(200 if mode=="full" else 206)
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)+int(mode=='wrong_total')}")
        self.send_header("Content-Length", str(len(body)))
        if mode=="gzip":
            self.send_header("Content-Encoding", "gzip")
        self.end_headers()
        self.wfile.write(body[:-1] if mode=="truncated" else body)
    def log_message(self, *args):
        pass


class Tests(unittest.TestCase):
    def setUp(self):
        self.server = ThreadingHTTPServer(("127.0.0.1",0),Handler)
        self.server.data = fixture()
        self.server.mode = "good"
        self.thread = threading.Thread(target=self.server.serve_forever,daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}/test"
    def tearDown(self):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()

    def remote(self, **kwargs):
        return BoundedRange(self.url,len(self.server.data),**kwargs)
    def test_exact_range_and_seek(self):
        s=self.remote()
        self.assertEqual(s.read(5),self.server.data[:5])
        s.seek(-10,io.SEEK_END)
        self.assertEqual(s.read(10),self.server.data[-10:])
        self.assertEqual(len(s.evidence),2)
    def test_reject_bad_responses(self):
        for mode in ("full","wrong_total","gzip","truncated"):
            with self.subTest(mode=mode):
                self.server.mode=mode
                with self.assertRaises((ValueError, OSError)):
                    self.remote().read(10)
    def test_range_caps(self):
        s=self.remote(request_cap=4,total_cap=5)
        self.assertEqual(len(s.read(4)),4)
        with self.assertRaises(ValueError): s.read(2)
        with self.assertRaises(ValueError): s.read(5)
        with self.assertRaises(ValueError): s.read()
        with self.assertRaises(ValueError): s.seek(-1)
    def test_synthetic_real_route_no_claim(self):
        for compression in (CompressionType.NONE,CompressionType.ZSTD,CompressionType.LZ4):
            with self.subTest(compression=compression):
                self.server.data=fixture(compression)
                s=self.remote()
                records,skew=qualify(s,1000,1003,topics=TOPICS)
                self.assertEqual(len(records),3)
                self.assertEqual(skew,200)
                derived,evidence=derived_mcap(records)
                readback=list(make_reader(io.BytesIO(derived),validate_crcs=True).iter_messages())
                self.assertEqual([r.data for _,_,r in readback],[r.data for _,_,r,_ in records])
                self.assertEqual(len(evidence),3)
                self.assertEqual(verify_derived(derived,evidence,topics=TOPICS),3)
                wrong=[dict(o) for o in evidence]
                wrong[0]["cdr_sha256"]="0"*64
                with self.assertRaisesRegex(ValueError,"observations"):
                    verify_derived(derived,wrong,topics=TOPICS)
    def test_bad_depth_and_skew_rejected(self):
        for bad_depth,skew in ((True,0),(False,1)):
            self.server.data=fixture(bad_depth=bad_depth,skew=skew)
            with self.assertRaises(ValueError):
                qualify(self.remote(),1000,1003,topics=TOPICS)
    def test_summary_crc_corruption_rejected(self):
        bad = bytearray(self.server.data)
        bad[-10] ^= 1  # summary CRC, not magic/trailing byte
        self.server.data=bytes(bad)
        with self.assertRaisesRegex(ValueError,"Summary CRC"):
            qualify(self.remote(),1000,1003,topics=TOPICS)

    def test_chunk_crc_corruption_rejected(self):
        self.server.data=fixture(CompressionType.NONE)
        summary=make_reader(io.BytesIO(self.server.data)).get_summary()
        index=summary.chunk_indexes[0]
        bad=bytearray(self.server.data)
        bad[index.chunk_start_offset+index.chunk_length-1] ^= 1
        self.server.data=bytes(bad)
        with self.assertRaisesRegex(ValueError,"Chunk CRC"):
            qualify(self.remote(),1000,1003,topics=TOPICS)

    def test_governed_file_two_restore_processes_on_synthetic_fixture(self):
        records, skew = qualify(self.remote(), 1000, 1003, topics=TOPICS)
        data, observations = derived_mcap(records)
        repo = Path(__file__).resolve().parents[3]
        tls_dir = repo / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = (str(tls_dir/"localhost-cert.pem"), str(tls_dir/"localhost-key.pem"))
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            source = work/"source"
            source.mkdir()
            (source/"capture.mcap").write_bytes(data)
            # Explicit synthetic fixture, never impersonate publisher evidence.
            (source/"capture.json").write_text(json.dumps({
                "qualification": "synthetic-loopback-fixture",
                "observations": observations, "skew_ns": skew}), encoding="utf-8")
            manifest = work/"manifest.json"
            manifest.write_text(json.dumps([
                {"path": "capture.mcap", "mimeType": "application/x-mcap"},
                {"path": "capture.json", "mimeType": "application/json"}]), encoding="utf-8")
            store = work/"objects"
            store.mkdir()
            fixture = CorpusHttpFixture(store)
            with fixture.worker(tls) as worker, coordinator(fixture.coordinator(worker), tls) as endpoint:
                env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                           PANGROVA_FILE_CA=tls[0], PANGROVA_REST_CA=tls[0])
                args = [sys.executable, str(_EXAMPLES/"multimodal_corpus.py"),
                        "--catalog", "lake", "--schema", "media", "--stage", "landing",
                        "--prefix", "synthetic-range", "--worker-origin", worker,
                        "--report", str(work/"report.json")]
                def invoke(extra):
                    result = subprocess.run(args + list(map(str, extra)), env=env,
                                            capture_output=True, text=True, timeout=45)
                    self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
                invoke(["--source-dir", source, "--manifest", manifest,
                        "--receipt-dir", work/"receipts"])
                for name in ("restore-A", "restore-B"):
                    restored = work/name
                    invoke(["--restore-to", restored])
                    self.assertEqual((restored/"capture.json").read_bytes(),
                                     (source/"capture.json").read_bytes())
                    self.assertEqual((restored/"capture.mcap").read_bytes(), data)
                    self.assertEqual(verify_derived(
                        (restored/"capture.mcap").read_bytes(), observations, topics=TOPICS), 3)
            self.assertFalse(fixture.auth_forwarded)

    def test_missing_stream_rejected(self):
        with self.assertRaises(ValueError):
            qualify(self.remote(),1000,1002,topics=TOPICS)

if __name__=="__main__": unittest.main()
