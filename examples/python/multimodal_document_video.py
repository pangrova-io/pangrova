"""External PDF/OCR and media-window fixtures for the multimodal FILE replay example."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess
import tempfile


def _run(*command):
    return subprocess.run(command, check=True, capture_output=True, timeout=60).stdout


def _render(pdf: Path, output: Path):
    _run("pdftoppm", "-f", "1", "-l", "1", "-singlefile", "-r", "144", "-png", str(pdf), str(output))


def _digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def prepare_page(directory: Path):
    from PIL import Image, ImageDraw, ImageFont

    with Image.new("RGB", (900, 380), "white") as page:
        draw = ImageDraw.Draw(page)
        draw.text((60, 70), "Returns within 30 days", fill="black",
                  font=ImageFont.load_default(size=56))
        page.save(directory / "policy.pdf", format="PDF", resolution=144.0)
    with tempfile.TemporaryDirectory() as scratch:
        page_png = Path(scratch) / "page"
        _render(directory / "policy.pdf", page_png)
        original = page_png.with_suffix(".png")
        text = _run("tesseract", str(original), "stdout", "-l", "eng").decode("utf-8")
        if "returns within 30 days" not in text.casefold():
            raise ValueError("The generated synthetic scan did not meet its expected OCR input")
        (directory / "page-1.txt").write_text(text, encoding="utf-8")
        citation = {"chunk_id": "policy-p1", "pdf": "policy.pdf", "page": 1, "dpi": 144,
                    "text_file": "page-1.txt", "raster_sha256": _digest(original)}
    (directory / "page-map.json").write_text(json.dumps(citation), encoding="utf-8")
    return {"policy.pdf": "application/pdf", "page-1.txt": "text/plain", "page-map.json": "application/json"}


def verify_page(directory: Path):
    row = json.loads((directory / "page-map.json").read_text(encoding="utf-8"))
    if (row.get("chunk_id"), row.get("pdf"), row.get("page"), row.get("dpi"), row.get("text_file")) != (
            "policy-p1", "policy.pdf", 1, 144, "page-1.txt"):
        raise ValueError("The OCR chunk must point to the exact original page")
    text = (directory / "page-1.txt").read_text(encoding="utf-8")
    if "returns within 30 days" not in text.casefold():
        raise ValueError("The known citation is missing from the recovered text")
    with tempfile.TemporaryDirectory() as scratch:
        output = Path(scratch) / "cited"
        _render(directory / "policy.pdf", output)
        if _digest(output.with_suffix(".png")) != row.get("raster_sha256"):
            raise ValueError("The citation resolved to different original page pixels")
    return {"pdf_pages": 1, "ocr_chunks": 1, "citation": "policy-p1"}


def _frame_hashes(path, filter_spec):
    command = ["ffmpeg", "-nostdin", "-v", "error", "-xerror", "-i", str(path),
               "-map", "0:v:0", "-an"]
    if filter_spec is not None:
        command += ["-vf", filter_spec]
    result = _run(*command, "-fps_mode", "passthrough", "-f", "framehash", "-").decode("ascii")
    # Framehash also emits timestamps; compare the hashes in presentation order
    # here because the rebased timestamp origin of the window is zero.
    return [line.rsplit(",", 1)[-1].strip() for line in result.splitlines()
            if line and not line.startswith("#")]


def prepare_video(directory: Path):
    _run("ffmpeg", "-nostdin", "-v", "error", "-xerror", "-n", "-f", "lavfi",
         "-i", "testsrc2=duration=4:size=64x48:rate=10", "-an", "-c:v", "mpeg4",
         "-pix_fmt", "yuv420p", str(directory / "motion.mp4"))
    row = {"clip_id": "motion-01", "video": "motion.mp4", "start_ms": 1000, "stop_ms": 3000,
           "synthetic_label": "test-pattern-motion"}
    (directory / "clips.json").write_text(json.dumps(row), encoding="utf-8")
    return {"motion.mp4": "video/mp4", "clips.json": "application/json"}


def verify_video(directory: Path):
    row = json.loads((directory / "clips.json").read_text(encoding="utf-8"))
    if row != {"clip_id": "motion-01", "video": "motion.mp4", "start_ms": 1000, "stop_ms": 3000,
               "synthetic_label": "test-pattern-motion"}:
        raise ValueError("The clip declaration does not identify the exact synthetic time window")
    source = directory / row["video"]
    all_frames = _frame_hashes(source, None)
    selected = _frame_hashes(source, "trim=start=1:end=3,setpts=PTS-STARTPTS")
    if len(all_frames) != 40 or len(selected) != 20 or selected != all_frames[10:30]:
        raise ValueError("The decoded clip differs from the independently selected half-open interval")
    return {"source_frames": len(all_frames), "clip_frames": len(selected), "clip_id": "motion-01"}
