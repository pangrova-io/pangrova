"""Run the installed SDK against the independent managed Blob fixtures."""

import hashlib
import io
import os
import sys
import unittest

from pangrova import Client, MediaRef


def connect():
    return Client(os.environ["PANGROVA_URL"], allow_insecure=True,
                  username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                  flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                  flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                  flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"])


def verify_oss(version, row_id, expected_size):
    check = unittest.TestCase()
    with connect() as client:
        media = client.media_ref(("blob_qualification", "default"), "retained_media", "payload",
                                 version=version, row_id=row_id)
        check.assertIsInstance(media, MediaRef)
        check.assertEqual(media.size, expected_size)
        digest = hashlib.sha256()
        with media.open() as stream:
            while page := stream.read(65536):
                digest.update(page)
            check.assertEqual(stream.tell(), media.size)
        print("Lance Python manifest=" + media.manifest_sha256 + " media=" + digest.hexdigest(),
              "python=" + sys.version.split()[0])


class ManagedMedia(unittest.TestCase):
    def test_selected_windows(self):
        with connect() as client:
            def resolve(version, row):
                return client.media_ref(("lance_physical", "default"), "records", "payload",
                                        version=version, row_id=row)

            self.assertIsNone(resolve(3, 2))
            empty = resolve(2, 1)
            self.assertEqual(empty.size, 0)
            self.assertEqual(empty.read_at(0, 0), b"")
            self.assertEqual(resolve(1, 0).read_at(1, 2), bytes.fromhex("ff00"))
            ref = resolve(4, 3)
            self.assertIsInstance(ref, MediaRef)
            expected = bytes.fromhex("41ff00") * (32 * 1024)
            self.assertEqual(ref.size, len(expected))
            with ref.open() as stream, ref.open() as second:
                stream.seek(-27, io.SEEK_END)
                self.assertEqual(stream.read(64), expected[-27:])
                self.assertEqual(stream.read(1), b"")
                self.assertEqual(second.tell(), 0)
                second.seek(65529)
                self.assertEqual(second.read(31), expected[65529:65560])
                self.assertEqual(second.seek(-31, io.SEEK_CUR), 65529)
                self.assertEqual(ref.read_at(29, 17), expected[29:46])
                self.assertEqual(second.tell(), 65529)
                stream.seek(0)
                digest = hashlib.sha256()
                while page := stream.read(65536):
                    digest.update(page)
                self.assertEqual(digest.digest(), hashlib.sha256(expected).digest())
            copied = resolve(5, 4)
            self.assertEqual(copied.size, len(expected) - 29)
            copied_digest = hashlib.sha256()
            with copied.open() as stream:
                while page := stream.read(65536):
                    copied_digest.update(page)
            self.assertEqual(copied_digest.digest(), hashlib.sha256(expected[17:-12]).digest())
            print("Lance Python manifest=" + copied.manifest_sha256 + " media=" + copied_digest.hexdigest(),
                  "python=" + sys.version.split()[0])


if __name__ == "__main__":
    if sys.argv[1:] == ["--current-oss"]:
        verify_oss(3, 2, 128 * 1024 - 29)
    elif sys.argv[1:] == ["--historical-oss"]:
        verify_oss(2, 0, 128 * 1024)
    else:
        unittest.main()
