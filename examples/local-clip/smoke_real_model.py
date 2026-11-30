"""Opt-in real model check: actual safetensors, actual HTTP, image/text cosine ranking."""
from __future__ import annotations

import argparse
import base64
import io
import json
import math
import threading
from http.server import HTTPServer
from pathlib import Path
from urllib.request import Request, urlopen

import clip_server as clip


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("--revision", required=True)
    args = parser.parse_args()
    from PIL import Image, ImageDraw

    model = clip.ClipModel(args.checkpoint, args.revision, threads=1)
    with HTTPServer(("127.0.0.1", 0), clip.handler_for(model)) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        endpoint = f"http://127.0.0.1:{server.server_port}/v1/clip-embeddings"

        def read(items, purpose):
            payload = {"model": clip.MODEL, "revision_sha256": args.revision,
                       "truncation": False, "input_type": purpose,
                       "inputs": [{"content": [item]} for item in items]}
            with urlopen(Request(endpoint, json.dumps(payload).encode(),
                                 {"Content-Type": "application/json"}), timeout=60) as reply:
                result = json.load(reply)
            assert result["model"] == clip.MODEL and result["revision_sha256"] == args.revision
            vectors = [entry["embedding"] for entry in result["data"]]
            assert len(vectors) == len(items)
            for vector in vectors:
                assert len(vector) == clip.DIMENSION and all(math.isfinite(v) for v in vector)
                assert abs(sum(v * v for v in vector) - 1) < 0.001
            return vectors

        try:
            text_items = [{"type": "text", "text": "a red square on white background"},
                          {"type": "text", "text": "a blue circle on white background"}]
            images = []
            for shape in ("square", "circle"):
                image = Image.new("RGB", (224, 224), "white")
                draw = ImageDraw.Draw(image)
                if shape == "square":
                    draw.rectangle((32, 32, 192, 192), fill="red")
                else:
                    draw.ellipse((32, 32, 192, 192), fill="blue")
                encoded = io.BytesIO()
                image.save(encoded, format="PNG")
                images.append({"type": "image_base64", "image_base64": "data:image/png;base64," +
                               base64.b64encode(encoded.getvalue()).decode()})
            text = read(text_items, "query")
            assert text == read(text_items, "document"), "CLIP purpose must preserve projection"
            image = read(images, "document")
            similarity = [[sum(a * b for a, b in zip(t, i)) for i in image] for t in text]
            assert similarity[0][0] > similarity[0][1] and similarity[1][1] > similarity[1][0], similarity
            print(json.dumps({"model": clip.MODEL, "checkpoint_manifest_sha256": args.revision,
                              "dimension": clip.DIMENSION, "cosine_similarity": similarity,
                              "actual_model_http": True, "same_query_document_projection": True}))
        finally:
            server.shutdown()
            worker.join()


if __name__ == "__main__":
    main()
