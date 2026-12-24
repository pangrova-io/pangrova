"""Bounded external ROS2 sample qualification; not a true-source acceptance claim."""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import struct
import time
import urllib.request
import zlib
from pathlib import Path

from mcap.reader import NonSeekingReader, SeekingReader
from mcap.records import Channel, Chunk, Message, Schema
from mcap.data_stream import ReadDataStream
from mcap.writer import Writer
from mcap_ros2.decoder import DecoderFactory

REVISION = "2abe4b4ed7e2151692eadcdde36143917a55592c"
SOURCE_SIZE = 4341680597
DECLARED_LFS_SHA256 = "8519bf4120aec0465da6474547eb63cff4846f7f0c8e6b7e7886b7d912d61676"
URL = (
    "https://huggingface.co/datasets/team-sobits/sobit_home_real-pnp_tea_trash-104ep_raw/"
    f"resolve/{REVISION}/throw_the_plastic_bottle_into_the_trash_bin_20260726_163929/"
    "episode_20260726_163950/episode_20260726_163950_0.mcap"
)
TOPICS = (
    "/sobit_home/head_camera/color/image_raw",
    "/sobit_home/head_camera/depth/image_raw",
    "/sobit_home/joint_states",
)
MAX_RANGE = 16 * 1024 * 1024
MAX_TRANSFER = 64 * 1024 * 1024
MAX_UNCOMPRESSED = 32 * 1024 * 1024
MAX_MESSAGES = 512
MAX_WINDOW_NS = 500_000_000


def digest(data):
    return hashlib.sha256(data).hexdigest()


class BoundedRange:
    """Read only exact requested HTTP ranges; never accept a full 200 response."""

    def __init__(self, url, size, *, request_cap=MAX_RANGE, total_cap=MAX_TRANSFER,
                 opener=urllib.request.urlopen, deadline_seconds=120):
        if size <= 0 or request_cap <= 0 or total_cap <= 0:
            raise ValueError("Invalid source/read budget")
        self.url = url
        self.size = size
        self.request_cap = request_cap
        self.total_cap = total_cap
        self.opener = opener
        self.deadline = time.monotonic() + deadline_seconds
        self.position = 0
        self.requested = 0
        self.evidence = []
        self.cached_spans = []

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=io.SEEK_SET):
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self.position, io.SEEK_END: self.size}
        if whence not in base or not 0 <= base[whence] + offset <= self.size:
            raise ValueError("Seek outside admitted source extent")
        self.position = base[whence] + offset
        return self.position

    def read(self, size=-1):
        if size < 0:
            raise ValueError("Whole-source read forbidden")
        if size == 0 or self.position == self.size:
            return b""
        count = min(size, self.size - self.position)
        for offset, cached in self.cached_spans:
            if offset <= self.position and self.position + count <= offset + len(cached):
                result = cached[self.position-offset:self.position-offset+count]
                self.position += count
                return result
        if count > self.request_cap or self.requested + count > self.total_cap or len(self.evidence) >= 1024:
            raise ValueError("Range byte budget exceeded")
        start, end = self.position, self.position + count - 1
        expected = f"bytes {start}-{end}/{self.size}"
        # Debit before the request, even on error.
        self.requested += count
        request = urllib.request.Request(
            self.url, headers={"Range": f"bytes={start}-{end}", "Accept-Encoding": "identity"}
        )
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Source qualification deadline exhausted")
        with self.opener(request, timeout=min(10, remaining)) as response:
            if self.url.startswith("https:") and not response.geturl().startswith("https:"):
                raise ValueError("Source redirect downgraded HTTPS")
            if response.status != 206:
                raise ValueError("HTTP server did not honor the byte range")
            for name, value in (("Content-Range", expected), ("Content-Length", str(count))):
                if response.headers.get_all(name) != [value]:
                    raise ValueError(f"Unexpected {name}")
            enc = response.headers.get_all("Content-Encoding") or ["identity"]
            if enc != ["identity"]:
                raise ValueError("Encoded or ambiguous range response")
            data = bytearray()
            while len(data) < count:
                if time.monotonic() >= self.deadline:
                    raise TimeoutError("Source qualification deadline exhausted")
                block = response.read(min(64*1024, count-len(data)))
                if not block:
                    break
                data.extend(block)
            data = bytes(data)
        if len(data) != count:
            raise ValueError("Range response length mismatch")
        self.position += count
        self.evidence.append({"offset": start, "length": count, "sha256": digest(data)})
        return data

    def readinto(self, buffer):
        data = self.read(len(buffer))
        buffer[:len(data)] = data
        return len(data)


def preflight_summary(stream):
    # MCAP footer = record header 9 + payload 20 + magic 8.
    footer_start = stream.size - 37
    if footer_start < 8:
        raise ValueError("Truncated MCAP source")
    stream.seek(footer_start)
    footer = stream.read(37)
    opcode, size, start, offsets, crc = struct.unpack_from("<BQQQI", footer)
    if (opcode != 2 or size != 20 or footer[-8:] != b"\x89MCAP0\r\n"
            or not 8 <= start < footer_start
            or (offsets and not start <= offsets <= footer_start)
            or footer_start-start > MAX_RANGE or not crc):
        raise ValueError("Missing or invalid indexed summary/CRC")
    stream.seek(start)
    summary = stream.read(footer_start-start)
    if zlib.crc32(footer[:25], zlib.crc32(summary)) != crc:
        raise ValueError("Summary CRC invalid")
    cursor = 0
    while cursor < len(summary):
        if len(summary)-cursor < 9:
            raise ValueError("Truncated summary record")
        op, length = struct.unpack_from("<BQ", summary, cursor)
        if op not in (3,4,8,10,11,13,14) or length > len(summary)-cursor-9:
            raise ValueError("Unexpected summary record or extent")
        cursor += length+9
    # Cache only the exact authenticated summary and footer. Official parser
    # can now seek/read small fields without repeating network range requests.
    stream.cached_spans.extend([(start, summary), (footer_start, footer)])


def exact_chunk(stream, index):
    # The SDK's indexed reader does not independently cap the raw Chunk header.
    # Verify index, actual record boundary and compression before decoding.
    if not (9 <= index.chunk_length <= MAX_RANGE and
            0 < index.uncompressed_size <= MAX_UNCOMPRESSED and
            0 <= index.chunk_start_offset <= stream.size - index.chunk_length):
        raise ValueError("Chunk outside bounded source extent")
    stream.seek(index.chunk_start_offset)
    record = stream.read(index.chunk_length)
    opcode, body_len = struct.unpack_from("<BQ", record)
    if opcode != 6 or body_len != len(record) - 9:
        raise ValueError("Chunk index/record length mismatch")
    body = io.BytesIO(record[9:])
    chunk = Chunk.read(ReadDataStream(body))
    if (body.tell() != body_len or chunk.uncompressed_size != index.uncompressed_size
            or chunk.compression != index.compression or len(chunk.data) != index.compressed_size
            or chunk.message_start_time != index.message_start_time
            or chunk.message_end_time != index.message_end_time):
        raise ValueError("Chunk record disagrees with admitted index")
    if chunk.compression == "":
        raw = chunk.data
    elif chunk.compression == "zstd":
        import zstandard
        # Reject frames that declare a different (or unknown) size; bounded read
        # limits both decoded output and Python allocation.
        if zstandard.frame_content_size(chunk.data) != chunk.uncompressed_size:
            raise ValueError("ZSTD frame size does not match chunk")
        # reject concatenations/trailing data rather than silently omit them
        raw = zstandard.ZstdDecompressor(
            max_window_size=MAX_UNCOMPRESSED // 1024
        ).decompress(chunk.data, max_output_size=chunk.uncompressed_size,
                     allow_extra_data=False)
    elif chunk.compression == "lz4":
        import lz4.frame
        info = lz4.frame.get_frame_info(chunk.data)
        if info["content_size"] != chunk.uncompressed_size:
            raise ValueError("LZ4 frame size does not match chunk")
        decoder = lz4.frame.LZ4FrameDecompressor()
        raw = decoder.decompress(chunk.data, max_length=chunk.uncompressed_size + 1)
        if not decoder.eof or decoder.unused_data:
            raise ValueError("Incomplete/concatenated LZ4 chunk")
    else:
        raise ValueError("Unknown chunk compression")
    if (len(raw) != chunk.uncompressed_size or not chunk.uncompressed_crc
            or zlib.crc32(raw) != chunk.uncompressed_crc):
        raise ValueError("Chunk CRC absent or invalid")
    return raw


def stamp_ns(message):
    stamp = message.header.stamp
    if stamp.sec < 0 or not 0 <= stamp.nanosec < 1_000_000_000:
        raise ValueError("Invalid ROS header time")
    return stamp.sec * 1_000_000_000 + stamp.nanosec


def validate_payload(topic, message, topics):
    stamp = stamp_ns(message)
    if not message.header.frame_id:
        raise ValueError("Missing frame identity")
    if topic in topics[:2]:
        bytes_per_pixel = ({"rgb8": 3, "bgr8": 3} if topic == topics[0]
                           else {"16UC1": 2, "32FC1": 4}).get(message.encoding)
        if (bytes_per_pixel is None or message.is_bigendian not in (0, 1)
                or not (0 < message.width <= 8192 and 0 < message.height <= 8192)
                or message.step < message.width * bytes_per_pixel
                or len(message.data) != message.step * message.height):
            raise ValueError("Invalid raw RGB or metric depth payload")
        if topic == topics[1]:
            order = ">" if message.is_bigendian else "<"
            fmt = order + ("H" if message.encoding == "16UC1" else "f")
            data = bytes(message.data)
            valid = False
            for row in range(message.height):
                line = data[row*message.step:row*message.step+message.width*bytes_per_pixel]
                # Invalid depth markers (zero/non-finite) are allowed, but at
                # least one actual positive metric-depth value is necessary.
                if any(math.isfinite(v[0]) and v[0] > 0 for v in struct.iter_unpack(fmt, line)):
                    valid = True
                    break
            if not valid:
                raise ValueError("No valid metric depth values")
    else:
        if (not message.name or len(set(message.name)) != len(message.name)
                or len(message.position) != len(message.name)
                or any(not math.isfinite(v) for v in message.position)):
            raise ValueError("Invalid joint telemetry")
        for extra in (message.velocity, message.effort):
            if len(extra) not in (0, len(message.name)) or any(not math.isfinite(v) for v in extra):
                raise ValueError("Invalid optional joint telemetry")
    return stamp


def indexed_summary(stream):
    preflight_summary(stream)
    stream.seek(0)
    reader = SeekingReader(stream, validate_crcs=True, record_size_limit=MAX_RANGE)
    if reader.get_header().profile != "ros2":
        raise ValueError("Source is not ROS2 MCAP")
    summary = reader.get_summary()
    if summary is None or not summary.chunk_indexes:
        raise ValueError("No range-seekable chunk summary; full scan forbidden")
    return summary


def qualify(stream, start_ns, end_ns, *, topics=TOPICS, max_skew_ns=100_000_000):
    if not (0 <= start_ns < end_ns and end_ns-start_ns <= MAX_WINDOW_NS
            and 0 <= max_skew_ns <= MAX_WINDOW_NS and len(set(topics)) == 3):
        raise ValueError("Invalid capture time window")
    summary = indexed_summary(stream)
    found = {topic: [] for topic in topics}
    expected_types = {topics[0]: "sensor_msgs/msg/Image", topics[1]: "sensor_msgs/msg/Image",
                      topics[2]: "sensor_msgs/msg/JointState"}
    factory = DecoderFactory()
    messages = []
    decoded_bytes = 0
    for index in summary.chunk_indexes:
        if index.message_end_time < start_ns or index.message_start_time >= end_ns:
            continue
        if decoded_bytes + index.uncompressed_size > MAX_TRANSFER:
            raise ValueError("Aggregate decoded chunk budget exceeded")
        raw = exact_chunk(stream, index)
        decoded_bytes += len(raw)
        offset = 0
        while offset < len(raw):
            if len(raw) - offset < 9:
                raise ValueError("Truncated chunk record")
            opcode, size = struct.unpack_from("<BQ", raw, offset)
            offset += 9
            if size > len(raw) - offset:
                raise ValueError("Chunk record overruns chunk")
            if opcode in (3,4):
                body = io.BytesIO(raw[offset:offset+size])
                actual = (Schema if opcode == 3 else Channel).read(ReadDataStream(body))
                expected = (summary.schemas if opcode == 3 else summary.channels).get(actual.id)
                if body.tell() != size or expected != actual:
                    raise ValueError("Chunk schema/channel conflicts with summary")
            elif opcode == 5:
                if size < 22:
                    raise ValueError("Truncated MCAP message")
                record = Message.read(ReadDataStream(io.BytesIO(raw[offset:offset+size])), size)
                channel = summary.channels[record.channel_id]
                if channel.topic in topics and start_ns <= record.log_time < end_ns:
                    schema = summary.schemas[channel.schema_id]
                    # ROS2 message names may be encoded with or without /msg/.
                    if (schema.name.replace("/msg/", "/") !=
                            expected_types[channel.topic].replace("/msg/", "/")
                            or schema.encoding != "ros2msg" or channel.message_encoding != "cdr"):
                        raise ValueError("Unexpected ROS2 schema or encoding")
                    decoder = factory.decoder_for(channel.message_encoding, schema)
                    if decoder is None:
                        raise ValueError("No matching CDR decoder")
                    if len(messages) >= MAX_MESSAGES:
                        raise ValueError("Observed message budget exceeded")
                    decoded = decoder(record.data)
                    stamp = validate_payload(channel.topic, decoded, topics)
                    found[channel.topic].append(stamp)
                    messages.append((schema, channel, record, stamp))
            else:
                # A valid qualification chunk contains only schema/channel/message.
                # Fail closed rather than silently interpreting an unknown record.
                raise ValueError("Unexpected record in source chunk")
            offset += size
    if any(not stamps for stamps in found.values()):
        raise ValueError("Required sensor stream absent in exact source window")
    skew = min(max(rgb, depth, joint) - min(rgb, depth, joint)
               for rgb in found[topics[0]]
               for depth in found[topics[1]]
               for joint in found[topics[2]])
    if skew > max_skew_ns:
        raise ValueError("Sensor streams do not align on original ROS header clock")
    return messages, skew


def observation(schema, channel, record, stamp):
    return {"topic": channel.topic, "log_time_ns": record.log_time,
            "publish_time_ns": record.publish_time, "ros_header_time_ns": stamp,
            "sequence": record.sequence, "cdr_sha256": digest(record.data),
            "schema_sha256": digest(schema.data), "schema_name": schema.name,
            "schema_encoding": schema.encoding, "message_encoding": channel.message_encoding,
            "channel_metadata_sha256": digest(
                json.dumps(channel.metadata, sort_keys=True, separators=(",", ":")).encode())}


def derived_mcap(messages):
    out = io.BytesIO()
    writer = Writer(out, enable_crcs=True, enable_data_crcs=True)
    writer.start(profile="ros2", library="Pangrova bounded qualification")
    schemas, channels = {}, {}
    evidence = []
    for schema, channel, record, stamp in messages:
        if schema.id not in schemas:
            schemas[schema.id] = writer.register_schema(schema.name, schema.encoding, schema.data)
        if channel.id not in channels:
            channels[channel.id] = writer.register_channel(
                channel.topic, channel.message_encoding, schemas[schema.id], channel.metadata)
        writer.add_message(channels[channel.id], record.log_time, record.data,
                           record.publish_time, record.sequence)
        evidence.append(observation(schema, channel, record, stamp))
    writer.finish()
    return out.getvalue(), evidence


def verify_derived(data, evidence, *, topics=TOPICS):
    # NonSeekingReader validates the derived complete data-section CRC and
    # individual chunk CRCs. Original source full data CRC is NOT claimed.
    rdr = NonSeekingReader(io.BytesIO(data), validate_crcs=True,
                           decoder_factories=[DecoderFactory()], record_size_limit=MAX_RANGE)
    actual = []
    for schema, channel, record, decoded in rdr.iter_decoded_messages(log_time_order=False):
        if schema is None or channel.topic not in topics or len(actual) >= MAX_MESSAGES:
            raise ValueError("Unexpected restored stream or schema")
        stamp = validate_payload(channel.topic, decoded, topics)
        actual.append(observation(schema, channel, record, stamp))
    if actual != evidence:
        raise ValueError("Restored CDR observations differ from source qualification")
    return len(actual)


def bounded_file(path, limit):
    if path.is_symlink() or not path.is_file():
        raise ValueError("Expected a regular local file")
    with path.open("rb") as source:
        data = source.read(limit + 1)
    if len(data) > limit:
        raise ValueError("Local verification byte budget exceeded")
    return data


def verify_directory(directory, expected_report):
    if expected_report.resolve().is_relative_to(directory.resolve()):
        raise ValueError("Keep pre-upload evidence outside the restored directory")
    trusted_bytes = bounded_file(expected_report, 2*1024*1024)
    if bounded_file(directory/"capture.json", 2*1024*1024) != trusted_bytes:
        raise ValueError("Restored provenance differs from pre-upload local evidence")
    report = json.loads(trusted_bytes)
    if (report.get("qualification") != "bounded_source_selection_not_sdk_roundtrip"
            or report.get("source_url") != URL or report.get("source_revision") != REVISION
            or report.get("source_size") != SOURCE_SIZE or report.get("license") != "Apache-2.0"
            or report.get("declared_lfs_sha256_not_recomputed") != DECLARED_LFS_SHA256):
        raise ValueError("Expected fixed publisher provenance")
    data = bounded_file(directory/"capture.mcap", MAX_TRANSFER)
    if len(data) != report["derived_size"] or digest(data) != report["derived_mcap_sha256"]:
        raise ValueError("Restored MCAP differs from pre-upload derived byte identity")
    return verify_derived(data, report["observations"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-ns", type=int)
    parser.add_argument("--end-ns", type=int)
    parser.add_argument("--output-directory", type=Path)
    parser.add_argument("--verify-directory", type=Path)
    parser.add_argument("--expected-report", type=Path)
    parser.add_argument("--inspect-summary", action="store_true",
                        help="Display only time extent and chunk counts; not a sample pass")
    args = parser.parse_args()
    if args.verify_directory is not None or args.expected_report is not None:
        if (args.verify_directory is None or args.expected_report is None
                or args.inspect_summary or any(v is not None for v in
                    (args.start_ns, args.end_ns, args.output_directory))):
            parser.error("verification requires only --verify-directory and --expected-report")
        verified = verify_directory(args.verify_directory, args.expected_report)
        print(json.dumps({"qualification": "derived_bytes_and_cdr_verified",
                          "observations": verified}))
        return
    stream = BoundedRange(URL, SOURCE_SIZE)
    if args.inspect_summary:
        if any(v is not None for v in (args.start_ns, args.end_ns, args.output_directory)):
            parser.error("--inspect-summary is mutually exclusive with selection options")
        summary = indexed_summary(stream)
        print(json.dumps({
            "qualification": "summary_only_not_sample",
            "source_revision": REVISION,
            "start_ns": min(x.message_start_time for x in summary.chunk_indexes),
            "end_ns": max(x.message_end_time for x in summary.chunk_indexes),
            "chunks": len(summary.chunk_indexes),
            "source_ranges": stream.evidence,
        }))
        return
    if any(v is None for v in (args.start_ns, args.end_ns, args.output_directory)):
        parser.error("selection requires --start-ns, --end-ns and --output-directory")
    messages, skew = qualify(stream, args.start_ns, args.end_ns)
    data, records = derived_mcap(messages)
    # No success artifact before every source qualification check passes.
    if len(data) > MAX_TRANSFER:
        raise ValueError("Derived output exceeds byte budget")
    verify_derived(data, records)
    args.output_directory.mkdir(mode=0o700, parents=False, exist_ok=False)
    (args.output_directory/"capture.mcap").write_bytes(data)
    report = {
        "qualification": "bounded_source_selection_not_sdk_roundtrip",
        "source_url": URL, "source_revision": REVISION, "source_size": SOURCE_SIZE,
        "publisher": "Soka University Team SOBITS",
        "source_license": "https://huggingface.co/datasets/team-sobits/sobit_home_real-pnp_tea_trash-104ep_raw",
        "license": "Apache-2.0", "declared_lfs_sha256_not_recomputed": DECLARED_LFS_SHA256,
        "source_ranges": stream.evidence, "window_ns": [args.start_ns, args.end_ns],
        "aligned_header_skew_ns": skew, "observations": records,
        "derived_mcap_sha256": digest(data), "derived_size": len(data),
    }
    (args.output_directory/"capture.json").write_text(json.dumps(report, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
