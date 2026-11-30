import base64
import json
import tempfile
import unittest
from pathlib import Path

import clip_server as clip


class ContractTest(unittest.TestCase):
    revision = "a" * 64

    def body(self, **overrides):
        request = {"model": clip.MODEL, "revision_sha256": self.revision, "truncation": False,
                   "input_type": "query", "inputs": [{"content": [{"type": "text", "text": "cat"}]}]}
        request.update(overrides)
        return json.dumps(request).encode()

    def test_exact_revision_and_native_text(self):
        self.assertEqual(("text", ["cat"]), clip.decode_request(self.body(), self.revision))
        with self.assertRaises(clip.InvalidRequest):
            clip.decode_request(self.body(revision_sha256="b" * 64), self.revision)
        with self.assertRaises(clip.InvalidRequest):
            clip.decode_request(self.body(truncation=True), self.revision)

    def test_governed_image_bytes_not_urls(self):
        encoded = base64.b64encode(b"fixture bytes").decode()
        body = self.body(inputs=[{"content": [{"type": "image_base64",
                                              "image_base64": "data:image/png;base64," + encoded}]}])
        self.assertEqual(("image_base64", [(b"fixture bytes", "image/png")]),
                         clip.decode_request(body, self.revision))
        with self.assertRaises(clip.InvalidRequest):
            clip.decode_request(self.body(inputs=[{"content": [{"type": "image_url",
                                                               "url": "https://example.org/x"}]}]), self.revision)

    def test_no_pickle_or_extra_model_files_and_wrong_weights_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / "pytorch_model.bin").write_bytes(b"pickle")
            with self.assertRaises(ValueError):
                clip.checkpoint_digest(path)
            (path / "pytorch_model.bin").unlink()
            for filename in clip.FILES:
                (path / filename).write_bytes(b"not model")
            with self.assertRaisesRegex(ValueError, "safetensors digest mismatch"):
                clip.checkpoint_digest(path)

    def test_duplicate_json_and_mixed_batch_rejected(self):
        with self.assertRaises(clip.InvalidRequest):
            clip.decode_request(b'{"model": "x", "model": "y"}', self.revision)
        with self.assertRaises(clip.InvalidRequest):
            clip.decode_request(self.body(inputs=[{"content": [{"type": "text", "text": "a"}]},
                {"content": [{"type": "image_base64", "image_base64": "data:image/png;base64,YQ=="}]}]),
                self.revision)


if __name__ == "__main__":
    unittest.main()
