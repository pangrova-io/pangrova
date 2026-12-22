"""Synthetic defect masks, georeferenced multispectral TIFF, and de-identified DICOM."""

from __future__ import annotations

import hashlib
import json
import struct


def prepare_defect(directory):
    from PIL import Image, ImageDraw

    images = directory / "images"
    masks = directory / "masks"
    images.mkdir()
    masks.mkdir()
    with Image.new("RGB", (16, 12), (130, 130, 130)) as image, Image.new("L", (16, 12), 0) as mask:
        box = (4, 3, 8, 5)
        ImageDraw.Draw(image).rectangle(box, fill=(210, 45, 45))
        ImageDraw.Draw(mask).rectangle(box, fill=255)
        image.save(images / "scratch.png")
        mask.save(masks / "scratch.png")
    row = {"sample_id": "synthetic-scratch", "image": "images/scratch.png", "mask": "masks/scratch.png",
           "class": "scratch", "coordinate_origin": "top-left"}
    (directory / "defect.json").write_text(json.dumps(row), encoding="utf-8")
    return {"images/scratch.png": "image/png", "masks/scratch.png": "image/png", "defect.json": "application/json"}


def verify_defect(directory):
    from PIL import Image

    row = json.loads((directory / "defect.json").read_text(encoding="utf-8"))
    if row != {"sample_id": "synthetic-scratch", "image": "images/scratch.png", "mask": "masks/scratch.png",
               "class": "scratch", "coordinate_origin": "top-left"}:
        raise ValueError("The defect mask and sample identity do not match")
    with Image.open(directory / row["image"]) as image, Image.open(directory / row["mask"]) as mask:
        if image.mode != "RGB" or mask.mode != "L" or image.size != (16, 12) or mask.size != image.size:
            raise ValueError("Defect and mask shapes or codecs do not match")
        marked = {(x, y) for y in range(12) for x in range(16) if mask.getpixel((x, y)) == 255}
        image_defect = {(x, y) for y in range(12) for x in range(16) if image.getpixel((x, y))[0] == 210}
        if set(mask.getdata()) != {0, 255} or marked != image_defect or len(marked) != 15:
            raise ValueError("Actual image pixels disagree with the decoded defect mask")
    return {"images": 1, "mask_pixels": len(marked), "class": row["class"]}


def prepare_satellite(directory):
    import numpy as np
    import tifffile

    bands = np.array([[[10, 12], [14, 16]], [[20, 22], [24, 26]], [[40, 42], [44, 46]],
                      [[80, 82], [84, 86]]], dtype="<u2")
    # GeoTIFF model pixel size, raster tie point and WGS 84 geographic CRS.
    tags = [(33550, "d", 3, (0.01, 0.01, 0.0), False),
            (33922, "d", 6, (0, 0, 0, 100, 20, 0), False),
            (34735, "H", 16, (1, 1, 0, 3, 1024, 0, 1, 2, 1025, 0, 1, 1, 2048, 0, 1, 4326), False)]
    tifffile.imwrite(directory / "tile.tiff", bands, photometric="minisblack", planarconfig="separate",
                      metadata={"axes": "SYX"}, extratags=tags)
    row = {"tile": "tile.tiff", "bands": ["blue", "green", "red", "nir"], "crs": "EPSG:4326",
           "sample_format": "uint16", "class": "synthetic-cover"}
    (directory / "tile.json").write_text(json.dumps(row), encoding="utf-8")
    return {"tile.tiff": "image/tiff", "tile.json": "application/json"}


def verify_satellite(directory):
    import numpy as np
    import tifffile

    row = json.loads((directory / "tile.json").read_text(encoding="utf-8"))
    if row != {"tile": "tile.tiff", "bands": ["blue", "green", "red", "nir"], "crs": "EPSG:4326",
               "sample_format": "uint16", "class": "synthetic-cover"}:
        raise ValueError("Spectral band metadata or spatial reference differs")
    with tifffile.TiffFile(directory / row["tile"]) as image:
        payload = image.asarray()
        tags = image.pages[0].tags
        dx, dy, _ = tags[33550].value
        i, j, _, x, y, _ = tags[33922].value
        reference = tags[34735].value
        if (payload.shape != (4, 2, 2) or payload.dtype.kind != "u" or payload.dtype.itemsize != 2
                or not np.array_equal(payload[:, 1, 1], [16, 26, 46, 86])
                or reference[-4:] != (2048, 0, 1, 4326)
                or abs((x + (1 - i) * dx) - 100.01) > 1e-8
                or abs((y - (1 - j) * dy) - 19.99) > 1e-8):
            raise ValueError("Decoded GeoTIFF pixels or CRS do not match the synthetic tile")
    return {"tiles": 1, "spectral_bands": 4, "crs": row["crs"]}


def prepare_dicom(directory):
    from pydicom.dataset import FileDataset, FileMetaDataset
    from pydicom.uid import ExplicitVRLittleEndian, SecondaryCaptureImageStorage

    meta = FileMetaDataset()
    meta.TransferSyntaxUID = ExplicitVRLittleEndian
    meta.MediaStorageSOPClassUID = SecondaryCaptureImageStorage
    meta.MediaStorageSOPInstanceUID = "2.25.25406511545952065851758712122603412071"
    dcm = FileDataset(str(directory / "synthetic.dcm"), {}, file_meta=meta, preamble=b"\0" * 128)
    dcm.SOPClassUID = meta.MediaStorageSOPClassUID
    dcm.SOPInstanceUID = meta.MediaStorageSOPInstanceUID
    dcm.Modality = "OT"
    dcm.PatientIdentityRemoved = "YES"
    dcm.Rows, dcm.Columns = 2, 3
    dcm.SamplesPerPixel = 1
    dcm.PhotometricInterpretation = "MONOCHROME2"
    dcm.BitsAllocated = dcm.BitsStored = 16
    dcm.HighBit, dcm.PixelRepresentation = 15, 0
    dcm.PixelData = struct.pack("<6H", 1, 128, 256, 1024, 2048, 65535)
    dcm.save_as(directory / "synthetic.dcm", enforce_file_format=True)
    row = {"source": "synthetic.dcm", "transfer_syntax": str(meta.TransferSyntaxUID),
           "pixels_sha256": hashlib.sha256(dcm.PixelData).hexdigest()}
    (directory / "dicom.json").write_text(json.dumps(row), encoding="utf-8")
    return {"synthetic.dcm": "application/dicom", "dicom.json": "application/json"}


def verify_dicom(directory):
    import pydicom
    from pydicom.uid import ExplicitVRLittleEndian

    row = json.loads((directory / "dicom.json").read_text(encoding="utf-8"))
    if row.get("source") != "synthetic.dcm" or row.get("transfer_syntax") != str(ExplicitVRLittleEndian):
        raise ValueError("Unexpected DICOM source or encapsulation")
    dcm = pydicom.dcmread(directory / "synthetic.dcm")
    if (dcm.file_meta.TransferSyntaxUID != ExplicitVRLittleEndian
            or dcm.get("PatientIdentityRemoved") != "YES" or "PatientName" in dcm or "PatientID" in dcm
            or hashlib.sha256(dcm.PixelData).hexdigest() != row.get("pixels_sha256")
            or dcm.pixel_array.tolist() != [[1, 128, 256], [1024, 2048, 65535]]):
        raise ValueError("Independent DICOM decoder disagrees with the synthetic pixel/identity contract")
    return {"dicom_instances": 1, "pixels": 6, "transfer_syntax": "Explicit VR Little Endian"}
