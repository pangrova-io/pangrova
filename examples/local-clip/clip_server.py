"""Optional offline CPU CLIP service. No model download, code plugins or credentials."""
from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import io
import json
import math
import os
import re
import socket
import stat
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

MODEL = "openai/clip-vit-base-patch32"
SOURCE_REVISION = "bf8895cff1da285aa497db31204d14464adcaa7c"
# Exact files acquired from the pinned official model revision. The safetensors
# digest is also published independently by its Hugging Face artifact page.
EXPECTED_ARTIFACT_SHA256 = {
    "config.json": "b575ef3c36f2a057fa19e221650105052d61cc9c1a972ec15019c6261ec98770",
    "merges.txt": "f526393189112391ce6f9795d4695f704121ce452c3aad1f5335cc41337eba85",
    "model.safetensors": "99d28a652e6ec46629ab7047a0ac82c69b1fe11e0ce672c43af65d3a9a3fc05d",
    "preprocessor_config.json": "910e70b3956ac9879ebc90b22fb3bc8a75b6a0677814500101a4c072bd7857bd",
    "special_tokens_map.json": "f8c0d6c39aee3f8431078ef6646567b0aba7f2246e9c54b8b99d55c22b707cbf",
    "tokenizer.json": "b556ac8c99757ffb677208af34bc8c6721572114111a6e0aaf5fa69ff0b8d842",
    "tokenizer_config.json": "34b7336e4bee12e0a9730eaf5189f582ef3c3eea5027f65730e5717256755aad",
    "vocab.json": "5047b556ce86ccaf6aa22b3ffccfc52d391ea4accdab9c2f2407da5b742d4363",
}
DIMENSION = 512
MAX_REQUEST = 12_000_000
MAX_MEDIA = 8_000_000
MAX_PIXELS = 16_000_000
MAX_BATCH = 16
FILES = frozenset(EXPECTED_ARTIFACT_SHA256)


class InvalidRequest(ValueError):
    """Client request is invalid; error body intentionally contains no input content."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def checkpoint_digest(directory: Path) -> str:
    """Hash exactly the immutable pinned checkpoint, tokenizer and preprocessor cohort."""
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("Checkpoint must be a regular local directory")
    if {item.name for item in directory.iterdir()} != FILES:
        raise ValueError("Checkpoint directory must contain exactly the eight approved model files")
    hashes = {}
    for name in sorted(FILES):
        file = directory / name
        metadata = file.lstat()
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size <= 0:
            raise ValueError("Checkpoint artifact must be a nonempty regular file")
        max_size = 700_000_000 if name == "model.safetensors" else 4_000_000
        if metadata.st_size > max_size:
            raise ValueError("Checkpoint artifact exceeds configured cohort size")
        hashes[name] = _sha256(file)
    if hashes["model.safetensors"] != EXPECTED_ARTIFACT_SHA256["model.safetensors"]:
        raise ValueError("Official CLIP safetensors digest mismatch")
    if hashes != EXPECTED_ARTIFACT_SHA256:
        raise ValueError("Pinned CLIP processor/tokenizer/config artifact digest mismatch")
    manifest = {"format": "pangrova-clip-checkpoint-v1", "model": MODEL,
                "source_revision": SOURCE_REVISION, "files": hashes}
    return hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _strict_json(data: bytes):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise InvalidRequest("Duplicate JSON field")
            result[key] = value
        return result
    return json.loads(data, object_pairs_hook=unique_object,
                      parse_constant=lambda _: (_ for _ in ()).throw(InvalidRequest("Invalid JSON number")))


def decode_request(body: bytes, revision: str) -> tuple[str, list]:
    """Return either ordered text items or decoded RGB images; never fetch URLs."""
    try:
        request = _strict_json(body)
        if not isinstance(request, dict) or set(request) - {
                "model", "revision_sha256", "truncation", "input_type", "inputs"}:
            raise InvalidRequest("Invalid request fields")
        if (request.get("model") != MODEL or request.get("revision_sha256") != revision
                or request.get("truncation") is not False
                or request.get("input_type") not in (None, "query", "document")):
            raise InvalidRequest("Model revision or semantic contract mismatch")
        inputs = request.get("inputs")
        if not isinstance(inputs, list) or not 1 <= len(inputs) <= MAX_BATCH:
            raise InvalidRequest("Invalid batch cardinality")
        modality = None
        items = []
        media_bytes = 0
        for entry in inputs:
            if not isinstance(entry, dict) or set(entry) != {"content"}:
                raise InvalidRequest("Invalid input envelope")
            content = entry["content"]
            if not isinstance(content, list) or len(content) != 1 or not isinstance(content[0], dict):
                raise InvalidRequest("Exactly one modality item required")
            item = content[0]
            kind = item.get("type")
            if kind not in ("text", "image_base64") or (modality is not None and modality != kind):
                raise InvalidRequest("Mixed or unsupported modality")
            modality = kind
            if kind == "text":
                if set(item) != {"type", "text"} or not isinstance(item["text"], str):
                    raise InvalidRequest("Invalid text")
                # 77 tokens are checked with the actual tokenizer before execution.
                if len(item["text"]) > 4096:
                    raise InvalidRequest("Text exceeds preliminary character bound")
                items.append(item["text"])
            else:
                value = item.get("image_base64")
                if set(item) != {"type", "image_base64"} or not isinstance(value, str):
                    raise InvalidRequest("Invalid image data")
                prefix, separator, encoded = value.partition(",")
                if not separator or prefix not in ("data:image/png;base64", "data:image/jpeg;base64"):
                    raise InvalidRequest("Only PNG/JPEG data URIs accepted")
                if len(encoded) > 4 * ((MAX_MEDIA + 2) // 3):
                    raise InvalidRequest("Encoded image exceeds media bound")
                raw = base64.b64decode(encoded, validate=True)
                media_bytes += len(raw)
                if not raw or media_bytes > MAX_MEDIA:
                    raise InvalidRequest("Media byte bound exceeded")
                items.append((raw, prefix.split(":")[1].split(";")[0]))
        return modality, items
    except (ValueError, TypeError, KeyError, UnicodeError, binascii.Error, RecursionError) as error:
        if isinstance(error, InvalidRequest):
            raise
        raise InvalidRequest("Malformed request") from None


class ClipModel:
    """Owns a verified CPU model with actual dual-encoder normalized projections."""

    def __init__(self, directory: Path, revision: str, threads: int):
        if checkpoint_digest(directory) != revision:
            raise ValueError("Checkpoint manifest digest mismatch")
        # Fail closed even if an installed library is configured to fetch auxiliary data.
        os.environ["HF_HUB_OFFLINE"] = "1"
        os.environ["TRANSFORMERS_OFFLINE"] = "1"
        os.environ["HF_HUB_DISABLE_TELEMETRY"] = "1"
        import torch
        from PIL import Image
        from transformers import CLIPImageProcessor, CLIPModel as HFModel, CLIPTokenizerFast

        torch.set_num_threads(threads)
        torch.set_num_interop_threads(1)
        self.torch = torch
        self.image = Image
        self.tokenizer = CLIPTokenizerFast.from_pretrained(str(directory), local_files_only=True)
        self.processor = CLIPImageProcessor.from_pretrained(str(directory), local_files_only=True)
        self.model = HFModel.from_pretrained(str(directory), local_files_only=True,
                                            use_safetensors=True).to(device="cpu", dtype=torch.float32).eval()
        if (self.model.config.projection_dim != DIMENSION
                or self.model.config.text_config.max_position_embeddings != 77
                or self.model.config.vision_config.image_size != 224
                or self.model.config.vision_config.patch_size != 32
                or checkpoint_digest(directory) != revision):
            raise ValueError("Checkpoint architecture or immutable identity mismatch")
        self.revision = revision

    def _image(self, raw: bytes, mime: str, remaining_pixels: int):
        expected = "PNG" if mime == "image/png" else "JPEG"
        try:
            with self.image.open(io.BytesIO(raw)) as source:
                if (source.format != expected or source.width * source.height > remaining_pixels
                        or source.width <= 0 or source.height <= 0 or getattr(source, "n_frames", 1) != 1):
                    raise InvalidRequest("Image format, size or frame count invalid")
                source.verify()
            with self.image.open(io.BytesIO(raw)) as source:
                return source.convert("RGB")
        except (OSError, ValueError, self.image.DecompressionBombError):
            raise InvalidRequest("Invalid image") from None

    def embed(self, modality: str, items: list) -> list[list[float]]:
        with self.torch.inference_mode():
            if modality == "text":
                inputs = self.tokenizer(items, padding=True, truncation=False, return_tensors="pt")
                if inputs.input_ids.shape[1] > 77:
                    raise InvalidRequest("Text exceeds CLIP positional token limit")
                projected = self.model.get_text_features(**inputs)
            else:
                images = []
                remaining_pixels = MAX_PIXELS
                for raw, mime in items:
                    image = self._image(raw, mime, remaining_pixels)
                    remaining_pixels -= image.width * image.height
                    images.append(image)
                inputs = self.processor(images=images, return_tensors="pt")
                projected = self.model.get_image_features(**inputs)
            if projected.shape != (len(items), DIMENSION):
                raise RuntimeError("Unexpected CLIP projection dimensions")
            norm = self.torch.linalg.vector_norm(projected, dim=-1, keepdim=True)
            if not self.torch.isfinite(projected).all() or not self.torch.isfinite(norm).all() or (norm <= 0).any():
                raise RuntimeError("Invalid CLIP projection")
            return (projected / norm).float().tolist()


def response(model: ClipModel, body: bytes) -> bytes:
    modality, items = decode_request(body, model.revision)
    vectors = model.embed(modality, items)
    if len(vectors) != len(items) or any(len(vector) != DIMENSION or
            any(not math.isfinite(value) for value in vector) for vector in vectors):
        raise RuntimeError("Incomplete CLIP embedding")
    return json.dumps({"object": "list", "model": MODEL, "revision_sha256": model.revision,
                       "data": [{"object": "embedding", "index": index, "embedding": vector}
                                for index, vector in enumerate(vectors)]},
                      separators=(",", ":"), allow_nan=False).encode()


def handler_for(model: ClipModel):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"

        def setup(self):
            self.request.settimeout(10)
            super().setup()

        def log_message(self, *_):
            pass

        def do_POST(self):
            try:
                if self.path != "/v1/clip-embeddings":
                    self.send_error(404)
                    return
                if self.headers.get("Transfer-Encoding") is not None:
                    raise InvalidRequest("Transfer encoding unsupported")
                lengths = self.headers.get_all("Content-Length", failobj=[])
                if len(lengths) != 1 or not lengths[0].isdigit():
                    raise InvalidRequest("Exactly one content length required")
                length = int(lengths[0])
                if length <= 0 or length > MAX_REQUEST:
                    raise InvalidRequest("Request size bound exceeded")
                if self.headers.get_content_type() != "application/json":
                    raise InvalidRequest("Only JSON accepted")
                body = self.rfile.read(length)
                if len(body) != length:
                    raise InvalidRequest("Incomplete body")
                payload = response(model, body)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            except (InvalidRequest, socket.timeout):
                self.send_error(400, "Invalid CLIP request")
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception:
                self.send_error(500, "CLIP inference failed")
    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("--revision")
    parser.add_argument("--print-revision", action="store_true")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--threads", type=int, default=2)
    args = parser.parse_args()
    if args.print_revision:
        print(checkpoint_digest(args.checkpoint))
        return
    if not args.revision or not re.fullmatch("[0-9a-f]{64}", args.revision):
        parser.error("A trusted --revision SHA-256 is required")
    if not 1 <= args.threads <= 8 or not 1 <= args.port <= 65535:
        parser.error("Invalid thread or port bounds")
    model = ClipModel(args.checkpoint, args.revision, args.threads)
    # Single inference at a time, fixed loopback address, no arbitrary bind or remote fetch.
    with HTTPServer(("127.0.0.1", args.port), handler_for(model)) as server:
        print(f"CLIP ready on loopback port {args.port}; revision {model.revision}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
