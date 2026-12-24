"""Strict original nonhuman classic CT DICOM qualification after admission.

Do not use this for patients or uncertain sources. A supplied independent
source/pixel review is required; structural checks do not certify de-identification.
Never modifies the source to force admission or prints raw identity values.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import struct
import warnings
from urllib.parse import urlsplit

import numpy as np
import pydicom
from pydicom.uid import CTImageStorage, ExplicitVRLittleEndian, UID

from multimodal_source_validation import bounded_file

MAX_SOURCE = 32 * 1024 * 1024
MAX_META = 128 * 1024
SHA = re.compile(r"[0-9a-f]{64}\Z")
LICENSES = {"https://creativecommons.org/licenses/by/3.0/",
            "https://creativecommons.org/licenses/by/4.0/",
            "https://creativecommons.org/licenses/by-sa/4.0/",
            "https://creativecommons.org/publicdomain/zero/1.0/"}
# PS3.3 C.7.1.1, C.7.2.1 and Frame of Reference Module: only explicit,
# zero-length Type 2 identity fields are admitted, not even padding/dummies.
EMPTY_TYPE2 = {
    0x00100010: "PN", 0x00100020: "LO", 0x00100030: "DA", 0x00100040: "CS",
    0x00080020: "DA", 0x00080030: "TM", 0x00080050: "SH", 0x00080090: "PN",
    0x00200010: "SH", 0x00201040: "LO",
}
# Restricted classic CT subset. Unknown/nonessential identifiers or narrative
# content, all sequences/private/overlay elements and encapsulated pixel data
# are rejected even if an external de-identification claim exists.
ALLOWED = {
    0x00020000: {"UL"}, 0x00020001: {"OB"}, 0x00020002: {"UI"},
    0x00020003: {"UI"}, 0x00020010: {"UI"}, 0x00020012: {"UI"},
    0x00020013: {"SH"},
    0x00080005: {"CS"}, 0x00080008: {"CS"}, 0x00080016: {"UI"},
    0x00080018: {"UI"}, 0x00080060: {"CS"}, 0x00080070: {"LO"},
    0x00120062: {"CS"}, 0x00120063: {"LO"},
    0x00180050: {"DS"}, 0x00180060: {"DS"}, 0x00180088: {"DS"},
    0x00180090: {"DS"}, 0x00181100: {"DS"}, 0x00181110: {"DS"},
    0x00181111: {"DS"}, 0x00181120: {"DS"}, 0x00181130: {"DS"},
    0x00181140: {"CS"}, 0x00181150: {"IS"}, 0x00181151: {"IS"},
    0x00181152: {"IS"}, 0x00181160: {"SH"}, 0x00181170: {"IS"},
    0x00181190: {"DS"}, 0x00181210: {"SH"}, 0x00185100: {"CS"},
    0x0020000D: {"UI"}, 0x0020000E: {"UI"}, 0x00200011: {"IS"},
    0x00200012: {"IS"}, 0x00200013: {"IS"}, 0x00200032: {"DS"},
    0x00200037: {"DS"}, 0x00200052: {"UI"}, 0x00201041: {"DS"},
    0x00280002: {"US"}, 0x00280004: {"CS"}, 0x00280010: {"US"},
    0x00280011: {"US"}, 0x00280030: {"DS"}, 0x00280100: {"US"},
    0x00280101: {"US"}, 0x00280102: {"US"}, 0x00280103: {"US"},
    0x00280120: {"US", "SS"}, 0x00280121: {"US", "SS"},
    0x00280301: {"CS"}, 0x00280302: {"CS"}, 0x00281050: {"DS"},
    0x00281051: {"DS"}, 0x00281052: {"DS"}, 0x00281053: {"DS"},
    0x00281054: {"LO"}, 0x7FE00010: {"OW"},
}
LONG_VR = {"OB", "OW", "OF", "OD", "OL", "OV", "SQ", "UC", "UR", "UT", "UN", "SV", "UV"}
MANUFACTURERS = {"", "GE MEDICAL SYSTEMS", "GE HEALTHCARE", "GE", "SIEMENS",
                 "SIEMENS HEALTHINEERS", "PHILIPS", "PHILIPS MEDICAL SYSTEMS",
                 "CANON", "CANON MEDICAL SYSTEMS", "TOSHIBA", "TOSHIBA MEDICAL SYSTEMS"}
METHODS = {"Basic Application Confidentiality Profile", "Nonhuman phantom",
           "Non-human phantom", "DICOM Basic Application Confidentiality Profile"}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def read_json(data):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate evidence key")
            result[key] = value
        return result
    return json.loads(data, object_pairs_hook=unique)


def https_source(url):
    if not isinstance(url, str):
        return False
    parsed = urlsplit(url)
    return (parsed.scheme == "https" and bool(parsed.hostname)
            and not parsed.username and not parsed.password and not parsed.query and not parsed.fragment)


def admission(data, source, review):
    if (not isinstance(source, dict)
            or set(source) != {"publisher_url", "object_url", "source_version", "license_url",
                               "nonhuman_evidence_url", "deidentification_evidence_url",
                               "original_sha256", "review_sha256"}
            or not all(https_source(source[name]) for name in
                       ("publisher_url", "object_url", "nonhuman_evidence_url", "deidentification_evidence_url"))
            or source["license_url"] not in LICENSES
            or not isinstance(source["source_version"], str)
            or not re.fullmatch(r"[A-Za-z0-9._:/@+()\-]{1,180}", source["source_version"])
            or source["source_version"].lower() in {"latest", "main", "master"}
            or source["original_sha256"] != digest(data)
            or source["review_sha256"] != digest(review)):
        raise ValueError("Missing or mismatched independently admitted original phantom evidence")
    reviewed = read_json(review)
    if (not isinstance(reviewed, dict)
            or set(reviewed) != {"source_sha256", "pixels_sha256", "outcome", "nonhuman_only", "method"}
            or reviewed["source_sha256"] != source["original_sha256"]
            or not isinstance(reviewed["pixels_sha256"], str)
            or SHA.fullmatch(reviewed["pixels_sha256"]) is None
            or reviewed["nonhuman_only"] is not True
            or reviewed["method"] != "independent-visual-review"
            or reviewed["outcome"] != "no-personal-data-confirmed"):
        raise ValueError("Missing independent full-pixel, nonhuman privacy review")
    return reviewed


def inspect_technical_value(tag, vr, value):
    """Check known technical VR encodings without emitting invalid raw text."""
    if tag == 0x7FE00010:
        return
    if vr == "UI":
        if len(value) > 64 or re.fullmatch(rb"[0-9]+(?:\.[0-9]+)*\x00?", value) is None:
            raise ValueError("Invalid technical UID encoding")
    elif vr in {"US", "SS", "UL"}:
        if len(value) != (4 if vr == "UL" else 2):
            raise ValueError("Invalid technical numeric encoding")
    elif vr == "OB":
        if tag != 0x00020001 or value != b"\0\1":
            raise ValueError("Unexpected metadata binary field")
    elif vr in {"DS", "IS"}:
        if value:
            for field in value.split(b"\\"):
                if (not 0 < len(field) <= (16 if vr == "DS" else 12)
                        or re.fullmatch(rb"[ +\-.0-9Ee]+" if vr == "DS" else rb"[ +\-0-9]+", field) is None
                        or not np.isfinite(float(field))):
                    raise ValueError("Invalid original technical decimal")
    elif vr == "CS":
        if value and any(len(field) > 16 or re.fullmatch(rb"[A-Z0-9_ ]*", field) is None
                         for field in value.split(b"\\")):
            raise ValueError("Unexpected technical code")
    elif vr in {"LO", "SH"}:
        text = value.decode("ascii").rstrip(" ")
        allowed = {
            0x00080070: text.upper() in MANUFACTURERS,
            0x00120063: text in METHODS,
            0x00281054: text == "HU",
            0x00020013: re.fullmatch(r"(?:PYDICOM ?[0-9.]+|OFFIS_DCMTK_[0-9]+|GDCM[0-9_.]+|GE[0-9_.]+|SIEMENS[0-9_.]+)", text) is not None,
            0x00181160: text.upper() in {"", "BODY FILTER", "HEAD FILTER", "BOWTIE", "BOW TIE", "WEDGE"},
            0x00181210: re.fullmatch(r"(?:[A-Z]{1,4}[0-9]{1,3}[A-Za-z]?|STANDARD|BONE|SOFT|LUNG|DETAIL|EDGE|)", text) is not None,
        }
        if not allowed.get(tag, False):
            raise ValueError("Unexpected technical text attribute")


def scan_structure(data):
    """Reject disallowed tags/lengths before any value decoding or pixel access."""
    if not 132 < len(data) <= MAX_SOURCE or data[:128] != b"\0"*128 or data[128:132] != b"DICM":
        raise ValueError("Invalid or nonzero DICOM preamble")
    offset = 132
    previous = -1
    elements = {}
    while offset < len(data):
        if len(data)-offset < 8:
            raise ValueError("Truncated DICOM tag header")
        group, element = struct.unpack_from("<HH", data, offset)
        tag = (group << 16) | element
        try:
            vr = data[offset+4:offset+6].decode("ascii")
        except UnicodeDecodeError:
            raise ValueError("Invalid explicit VR") from None
        header = 12 if vr in LONG_VR else 8
        if len(data)-offset < header or (header == 12 and data[offset+6:offset+8] != b"\0\0"):
            raise ValueError("Truncated or invalid explicit VR header")
        length = struct.unpack_from("<I" if header == 12 else "<H", data, offset+(8 if header == 12 else 6))[0]
        if (tag <= previous or group & 1 or group in range(0x5000, 0x6100)
                or vr in {"SQ", "UN"} or length == 0xFFFFFFFF or length % 2
                or offset+header+length > len(data)):
            raise ValueError("Rejected unsafe DICOM structure")
        if tag in EMPTY_TYPE2:
            if vr != EMPTY_TYPE2[tag] or length != 0:
                raise ValueError("Identity Type 2 attribute is not strictly zero-length")
        elif tag not in ALLOWED or vr not in ALLOWED[tag]:
            raise ValueError("Unexpected or nonessential DICOM element")
        if tag not in EMPTY_TYPE2 and tag != 0x7FE00010:
            inspect_technical_value(tag, vr, data[offset+header:offset+header+length])
        elements[tag] = (offset+header, length)
        previous = tag
        offset += header + length
    if not set(EMPTY_TYPE2) <= set(elements) or 0x7FE00010 not in elements:
        raise ValueError("Required original zero-length Type 2 fields or pixels absent")
    if 0x00020000 not in elements:
        raise ValueError("Missing original file meta group length")
    offset, length = elements[0x00020000]
    end = max((start+size for tag, (start,size) in elements.items() if tag >> 16 == 2), default=0)
    if length != 4 or struct.unpack_from("<I", data, offset)[0] != end-offset-length:
        raise ValueError("Original file meta group length differs from structure")
    return elements


def finite(values, shape):
    array = np.asarray(values, dtype=np.float64)
    if array.shape != shape or not np.isfinite(array).all():
        raise ValueError("Invalid original CT geometry")
    return array


def qualify(data, source, review):
    reviewed = admission(data, source, review)
    elements = scan_structure(data)
    # Only after the complete structural deny/allow-list has succeeded.
    # Some third-party validation warnings echo raw values; the strict local
    # qualifier never emits those, even for an initially admitted source.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return decode_admitted(data, source, review, reviewed, elements)


def decode_admitted(data, source, review, reviewed, elements):
    ds = pydicom.dcmread(io.BytesIO(data))
    if (ds.file_meta.TransferSyntaxUID != ExplicitVRLittleEndian
            or ds.SOPClassUID != CTImageStorage or ds.file_meta.MediaStorageSOPClassUID != CTImageStorage
            or ds.SOPInstanceUID != ds.file_meta.MediaStorageSOPInstanceUID or ds.Modality != "CT"
            or ds.get("PatientIdentityRemoved") != "YES" or ds.get("BurnedInAnnotation") != "NO"
            or ds.get("RecognizableVisualFeatures", "NO") != "NO"
            or ds.get("DeidentificationMethod") not in METHODS
            or str(ds.get("Manufacturer", "")).upper() not in MANUFACTURERS):
        raise ValueError("Original CT instance fails transfer/privacy/source contract")
    if str(ds.get("SpecificCharacterSet", "")) not in {"", "ISO_IR 6", "ISO_IR 100", "ISO_IR 192"}:
        raise ValueError("Unrecognized original character set")
    # Avoid nonessential free-text values even within selected technical VRs.
    for name in ("ConvolutionKernel", "FilterType", "ImplementationVersionName"):
        value = ds.file_meta.get(name) if name == "ImplementationVersionName" else ds.get(name)
        if value is not None and not re.fullmatch(r"[A-Za-z0-9_.+\-]{0,32}", str(value)):
            raise ValueError("Unexpected technical text attribute")
    for name in ("PatientPosition", "RotationDirection"):
        value = ds.get(name)
        if value is not None and str(value) not in ({"", "HFS", "HFP", "HFDR", "HFDL", "FFS", "FFP", "FFDR", "FFDL"}
                                                     if name == "PatientPosition" else {"", "CW", "CC"}):
            raise ValueError("Unexpected technical orientation value")
    image_type = ds.get("ImageType", [])
    if not image_type or any(str(v) not in {"ORIGINAL", "PRIMARY", "AXIAL", "DERIVED", "SECONDARY"}
                             for v in image_type):
        raise ValueError("Unexpected image type/source text")
    if ds.get("RescaleType", "HU") != "HU":
        raise ValueError("Unexpected CT intensity unit")
    for name in ("StudyInstanceUID", "SeriesInstanceUID", "SOPInstanceUID", "FrameOfReferenceUID"):
        if not UID(str(ds[name].value)).is_valid:
            raise ValueError("Invalid original technical UID")
    rows, cols = int(ds.Rows), int(ds.Columns)
    bits, rep = int(ds.BitsStored), int(ds.PixelRepresentation)
    if (not 1 <= rows <= 4096 or not 1 <= cols <= 4096 or rows*cols*2 > MAX_SOURCE
            or ds.SamplesPerPixel != 1 or ds.BitsAllocated != 16 or not 1 <= bits <= 16
            or ds.HighBit != bits-1 or rep not in (0, 1)
            or ds.PhotometricInterpretation not in {"MONOCHROME1", "MONOCHROME2"}):
        raise ValueError("Unsupported original bounded uncompressed CT pixel format")
    start, length = elements[0x7FE00010]
    raw = data[start:start+length]
    if length != rows*cols*2 or raw != ds.PixelData or digest(raw) != reviewed["pixels_sha256"]:
        raise ValueError("Original unmodified pixel digest or length differs from reviewed bytes")
    pixels = ds.pixel_array
    # Decode bits explicitly, including signed values and unused high bits.
    raw_words = np.frombuffer(raw, dtype="<u2").astype(np.int32)
    mask = (1 << bits)-1
    decoded = raw_words & mask
    high = raw_words & (0xFFFF ^ mask)
    if np.any(high):
        # Unused bit planes must not silently carry an embedded overlay.
        # The whole image may be canonically sign-extended, but per-pixel
        # freedom between zero and sign extension could hide an overlay.
        canonical = np.where(decoded & (1 << (bits-1)), 0xFFFF ^ mask, 0)
        if not rep or not np.array_equal(high, canonical):
            raise ValueError("Noncanonical unused pixel bits; possible embedded overlay")
    if rep:
        decoded = np.where(decoded & (1 << (bits-1)), decoded-(1 << bits), decoded)
    if pixels.shape != (rows, cols) or not np.array_equal(pixels, decoded.reshape(rows, cols)):
        raise ValueError("Independent DICOM pixel decoder disagrees with original bytes")
    orientation = finite(ds.ImageOrientationPatient, (6,)).reshape(2, 3)
    if not np.allclose(orientation @ orientation.T, np.eye(2), rtol=0, atol=1e-4):
        raise ValueError("Original CT orientation is not orthonormal")
    position = finite(ds.ImagePositionPatient, (3,))
    spacing = finite(ds.PixelSpacing, (2,))
    thickness = float(ds.SliceThickness)
    slope, intercept = float(ds.RescaleSlope), float(ds.RescaleIntercept)
    if (np.any(spacing <= 0) or not np.isfinite([thickness, slope, intercept]).all()
            or thickness <= 0 or slope == 0):
        raise ValueError("Original CT spacing, thickness or rescale is invalid")
    return {"qualification": "local_CT_semantics_not_source_admission_or_production",
            "source_sha256": digest(data), "source_bytes": len(data), "review_sha256": digest(review),
            "raw_pixel_sha256": digest(raw), "decoded_int32_sha256": digest(decoded.astype("<i4").tobytes()),
            "series_uid_sha256": digest(str(ds.SeriesInstanceUID).encode()),
            "instance_uid_sha256": digest(str(ds.SOPInstanceUID).encode()), "rows": rows, "columns": cols,
            "spacing": spacing.tolist(), "orientation": orientation.reshape(-1).tolist(),
            "position": position.tolist(), "slice_thickness": thickness,
            "rescale": [slope, intercept], "pixel_representation": rep,
            "transfer_syntax": "Explicit VR Little Endian"}


def write_json(path, value):
    with path.open("x", encoding="utf-8") as target:
        json.dump(value, target, indent=2, sort_keys=True)
        target.write("\n")


def prepare(source_path, capture_path, review_path, directory, expected_report, manifest):
    if (directory.exists() or directory.is_symlink() or expected_report.exists() or manifest.exists()
            or expected_report.resolve() == manifest.resolve()
            or expected_report.resolve().is_relative_to(directory.resolve())
            or manifest.resolve().is_relative_to(directory.resolve())):
        raise ValueError("Use fresh separate qualification paths")
    data = bounded_file(source_path, MAX_SOURCE)
    capture = bounded_file(capture_path, MAX_META)
    reviewed = bounded_file(review_path, MAX_META)
    result = qualify(data, read_json(capture), reviewed)
    result["source_capture_sha256"] = digest(capture)
    directory.mkdir(mode=0o700)
    created = []
    try:
        (directory / "original.dcm").write_bytes(data)
        (directory / "source-capture.json").write_bytes(capture)
        (directory / "independent-review.json").write_bytes(reviewed)
        write_json(expected_report, result)
        created.append(expected_report)
        write_json(manifest, [{"path": "original.dcm", "mimeType": "application/dicom"},
                              {"path": "source-capture.json", "mimeType": "application/json"},
                              {"path": "independent-review.json", "mimeType": "application/json"}])
        created.append(manifest)
    except Exception:
        shutil.rmtree(directory)
        for path in created:
            path.unlink()
        raise
    return result


def verify(directory, expected_report):
    from multimodal_source_validation import from_root
    data = bounded_file(from_root(directory, "original.dcm"), MAX_SOURCE)
    capture = bounded_file(from_root(directory, "source-capture.json"), MAX_META)
    reviewed = bounded_file(from_root(directory, "independent-review.json"), MAX_META)
    result = qualify(data, read_json(capture), reviewed)
    result["source_capture_sha256"] = digest(capture)
    if result != read_json(bounded_file(expected_report, MAX_META)):
        raise ValueError("Restored original CT bytes, evidence or geometry differ")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="operation", required=True)
    prep = sub.add_parser("prepare")
    for name in ("source", "capture-manifest", "independent-review", "directory", "report", "manifest"):
        prep.add_argument("--"+name, type=Path, required=True)
    replay = sub.add_parser("verify")
    replay.add_argument("--directory", type=Path, required=True)
    replay.add_argument("--expected-report", type=Path, required=True)
    args = parser.parse_args()
    result = (prepare(args.source, args.capture_manifest, args.independent_review, args.directory,
                      args.report, args.manifest) if args.operation == "prepare"
              else verify(args.directory, args.expected_report))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # Never emit parser messages or source fields, even on rejected objects.
        raise SystemExit("Original CT qualification failed: "+type(error).__name__) from None
