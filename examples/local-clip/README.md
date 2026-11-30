# Optional pinned CPU CLIP embedding endpoint

This developer integration uses the actual text and image projection heads of
[OpenAI CLIP ViT-B/32](https://huggingface.co/openai/clip-vit-base-patch32)
through [Transformers 4.52.2](https://huggingface.co/docs/transformers/v4.52.2/en/model_doc/clip).
Both modalities return normalized FP32 512-dimensional vectors. QUERY,
DOCUMENT and RAW use the same native dual encoder (no prefixes or generated
captions). The compatible metric must still be specified in the index contract.

## Prepare a reproducible deployment

Acquire the following files from the exact
[official model revision](https://huggingface.co/openai/clip-vit-base-patch32/tree/bf8895cff1da285aa497db31204d14464adcaa7c)
into an operator-controlled read-only directory: `config.json`, `merges.txt`,
`model.safetensors`, `preprocessor_config.json`, `special_tokens_map.json`,
`tokenizer.json`, `tokenizer_config.json`, and `vocab.json`.
No pickle, remote model code, symlink, or extra artifact is accepted. The
[official safetensors SHA-256](https://huggingface.co/openai/clip-vit-base-patch32/blob/bf8895cff1da285aa497db31204d14464adcaa7c/model.safetensors)
is checked before model loading, together with the exact digests of all seven
configuration, tokenizer and processor files obtained from that pinned revision. Review the [CLIP model card and limitations](https://github.com/openai/CLIP/blob/main/model-card.md)
and the [MIT license](https://github.com/openai/CLIP/blob/main/LICENSE).

Use an isolated Python environment. Install the pinned CPU PyTorch wheel from
the official CPU index, then install the remaining dependencies from
`requirements.txt`. Review and lock the complete dependency environment for
a production deployment. The server itself performs no download.

```bash
python -m pip install torch==2.5.1 --index-url https://download.pytorch.org/whl/cpu
python -m pip install -r requirements.txt
python clip_server.py /absolute/read-only/checkpoint --print-revision
python clip_server.py /absolute/read-only/checkpoint --revision <trusted-manifest-sha256> --port 8765
```

The operator must qualify the printed complete checkpoint digest against the
trusted artifacts and deployment environment before configuring it. A digest
computed from arbitrary files alone is not a signed qualification.

Configure the Worker model under `worker.ai.models.<id>` with provider
`local-clip`, provider-model `openai/clip-vit-base-patch32`,
endpoint `http://127.0.0.1:8765/v1/clip-embeddings`, authentication `none`,
explicit deployment version, provider-revision-sha256 equal to the trusted
manifest digest, embedding-dimension `512`, capabilities `embedding`,
modalities `TEXT,IMAGE`, batch size at most 16, positive governed media and
request limits (at most 8,000,000 media bytes, 12,000,000 HTTP request bytes,
1,000,000 response bytes), and all usual task limits and FILE storage.
No query or document prefix is accepted. The endpoint binds only loopback and
handles one request at a time; isolate it in the same trusted Worker network
namespace. It is not an independent multi-tenant service.

The Worker verifies the exact model and immutable checkpoint digest in every
response. Wrong revisions, invalid cardinality, missing/nonfinite coordinates,
oversized input and incomplete payloads fail closed. The model strictly
rejects text beyond 77 CLIP positions instead of truncating. This is an
optional local deployment, not an automatically qualified indexed retrieval
provider: signed V163 qualification must additionally attest the exact
deployment signature, provider revision, producer/query compatibility and
distance metric. No hosted model or synthetic vectors establish that proof.

Run protocol-only tests (no model or network required) using
`python -m unittest -v` in this directory.

After installing the model environment and qualifying the checkpoint digest,
run the optional real-weight inference smoke test:

```bash
python smoke_real_model.py /absolute/read-only/checkpoint --revision <trusted-manifest-sha256>
```

It starts the actual loopback HTTP handler, runs both official encoders on
two fixture images and text, verifies dimensions/normalization and
cross-modal ranking, and checks query/document projection stability. This
single fixture is not a signed production qualification.
