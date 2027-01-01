---
title: "AI Functions"
description: "AI_COMPLETE, AI_CLASSIFY, AI_EMBED, multimodal functions, model DDL, and backfill"
---

# AI Functions

Pangrova is an AI-native distributed SQL query engine. AI capabilities are exposed as standard SQL functions, enabling seamless integration of LLM inference, embedding generation, and multimodal processing directly within SQL queries.

> **Calling convention:** AI functions use `(model, input...) → output`. Model names
> refer to explicitly configured deployments; embedding catalog registration alone
> does not install a model service. Batching depends on the function and provider.
> Generation settings do not guarantee deterministic, valid, or policy-compliant output.

> **Access:** every call that names a governed model — text generation, multimodal
> generation, `AI_EMBED`, and the Cross-Encoder reranker in
> [RERANK BY](vector-search.md#rerank-by-clause) — requires the authenticated principal
> to hold `USAGE_MODEL` on that exact model name, or a provisioned account-wide `*`
> model grant. The Coordinator checks the privilege before it resolves a Worker
> deployment, so an unauthorized query receives no model binding; without a configured
> access-control provider the invocation is denied rather than allowed. Grant and revoke
> syntax is in [DDL](../ddl.md#governed-ai-model-privileges). Embedding models are
> additionally gated by the admin and usage roles recorded on the catalog entry, so both
> gates apply to them.

---

## Inference Functions

### AI_COMPLETE

**Synopsis:**

```sql
AI_COMPLETE(model VARCHAR, prompt VARCHAR) → VARCHAR
AI_COMPLETE(model VARCHAR, prompt VARCHAR, file FILE) → VARCHAR       -- Multimodal
AI_COMPLETE(model VARCHAR, prompt VARCHAR, json_mode VARCHAR) → VARCHAR -- JSON output
```

**Description:** General-purpose text generation and completion. Sends a prompt to the exact configured model deployment and returns generated text. Multimodal input is admitted only when that model's exact provider dialect advertises the FILE modality.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Model name (e.g., `'llama3'`, `'gpt-4o'`) |
| `prompt` | VARCHAR | Text prompt for the model |
| `file` | FILE (optional) | Governed FILE input supported by the exact model dialect; chat-completions accepts images only |
| `json_mode` | VARCHAR (optional) | Set to `'true'` for JSON-structured output |

**Example:**

```sql
-- Basic text completion
SELECT AI_COMPLETE('llama3', 'Explain quantum computing in one sentence') AS answer;

-- Multimodal: describe an image
SELECT AI_COMPLETE('gpt-4o', 'Describe this image',
       FILE_FROM_URL('https://media.example/photo.jpg')) AS description;

-- JSON mode output
SELECT AI_COMPLETE('llama3', 'List 3 colors as JSON array', 'true') AS json_result;
```

**Notes:**
- Supports batch execution for multiple rows
- When the third parameter is a FILE, its MIME must match the model's advertised modality; an unsupported dialect fails before provider I/O
- The string `'true'` requests provider JSON mode; the function does not locally validate the returned JSON

**See Also:** [AI_SUMMARIZE](#ai_summarize), [AI_EXTRACT](#ai_extract)

---

### AI_CLASSIFY

**Synopsis:**

```sql
AI_CLASSIFY(model VARCHAR, text VARCHAR, labels VARCHAR) → VARCHAR
```

**Description:** Prompts the model to choose one of the supplied labels and returns
its stripped text. Membership in the label set is not locally enforced; validate
the response before using it as a categorical value.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Model name |
| `text` | VARCHAR | Text to classify |
| `labels` | VARCHAR | Comma-separated list of possible labels |

**Example:**

```sql
SELECT AI_CLASSIFY('llama3', 'I love this product!', 'positive,negative,neutral') AS sentiment;
-- Result: 'positive'

-- Classify support tickets
SELECT ticket_id,
       AI_CLASSIFY('llama3', description, 'bug,feature_request,question') AS category
FROM support_tickets;
```

**Notes:**
- Labels constrain the prompt, not the returned domain. Validate provider text in the application.
- Batching depends on the configured execution path.

**See Also:** [AI_FILTER](#ai_filter), [AI_GUARD](#ai_guard)

---

### AI_SUMMARIZE

**Synopsis:**

```sql
AI_SUMMARIZE(model VARCHAR, text VARCHAR) → VARCHAR
```

**Description:** Generates a concise summary of the input text.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Model name |
| `text` | VARCHAR | Text to summarize |

**Example:**

```sql
SELECT AI_SUMMARIZE('llama3', content) AS summary
FROM articles
WHERE published_date >= DATE '2024-01-01';
```

**Notes:**
- Supports batch execution
- Output length is determined by the model's default behavior

**See Also:** [AI_COMPLETE](#ai_complete), [AI_EXTRACT](#ai_extract)

---

### AI_FILTER

**Synopsis:**

```sql
AI_FILTER(model VARCHAR, text VARCHAR, criteria VARCHAR) → BOOLEAN
```

**Description:** Evaluates whether the input text matches the specified criteria. Returns `TRUE` if the text satisfies the criteria, `FALSE` otherwise.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Model name |
| `text` | VARCHAR | Text to evaluate |
| `criteria` | VARCHAR | Natural language filter criteria |

**Example:**

```sql
-- Filter reviews mentioning product quality
SELECT * FROM reviews
WHERE AI_FILTER('llama3', review_text, 'mentions product quality or durability');

-- Preview for application review rather than deleting from model output alone
SELECT comment_id, content FROM comments
WHERE AI_FILTER('llama3', content, 'contains hate speech or harassment');
```

**Notes:**
- Returns a BOOLEAN value (not VARCHAR)
- Does not support batch execution (evaluated per-row)
- Generation parameters do not guarantee deterministic provider output; the function recognizes normalized true/yes/1 tokens as true.

**See Also:** [AI_GUARD](#ai_guard), [AI_CLASSIFY](#ai_classify)

---

### AI_EXTRACT

**Synopsis:**

```sql
AI_EXTRACT(model VARCHAR, text VARCHAR, schema_json VARCHAR) → VARCHAR
```

**Description:** Prompts the model to extract fields using the supplied schema text
and requests JSON output. The function returns the provider's text; it does not
locally validate JSON syntax or schema conformance.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Model name |
| `text` | VARCHAR | Source text to extract from |
| `schema_json` | VARCHAR | JSON schema defining the extraction target |

**Example:**

```sql
-- Extract contact information
SELECT AI_EXTRACT('llama3', email_body,
    '{"name": "string", "email": "string", "phone": "string"}') AS contact_info
FROM emails;

-- Extract product attributes
SELECT product_id,
       AI_EXTRACT('llama3', description,
           '{"color": "string", "size": "string", "material": "string"}') AS attributes
FROM products;
```

**Notes:**
- Requests deterministic JSON generation parameters from the provider
- Returned text is not locally parsed or checked against the supplied schema; validate it before use
- The current function invokes its provider per row

**See Also:** [AI_COMPLETE](#ai_complete), [AI_CLASSIFY](#ai_classify)

---

### AI_GUARD

**Synopsis:**

```sql
AI_GUARD(model VARCHAR, text VARCHAR, policy VARCHAR) → VARCHAR
```

**Description:** Content safety evaluation. Checks whether the input text complies with the specified policy. Returns `'PASS'` if compliant, or `'FAIL: <reason>'` with an explanation if non-compliant.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Model name |
| `text` | VARCHAR | Text to evaluate |
| `policy` | VARCHAR | Safety policy description |

**Example:**

```sql
-- Check content safety
SELECT AI_GUARD('llama3', user_message,
    'No personal information, no offensive language') AS safety_check
FROM messages;

-- Filter unsafe content
SELECT * FROM posts
WHERE AI_GUARD('llama3', content, 'appropriate for all ages') = 'PASS';
```

**Notes:**
- Returns the provider's text; the requested PASS/FAIL format and policy outcome are not locally enforced.
- Evaluates per row. The application owns validation and decisions based on results.

**See Also:** [AI_FILTER](#ai_filter), [AI_CLASSIFY](#ai_classify)

---

### AI_PREDICT

**Synopsis:**

```sql
AI_PREDICT(model VARCHAR, features VARCHAR) → VARCHAR
```

**Description:** Makes predictions based on input features using the specified model. Suitable for regression, classification, and other prediction tasks.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Model name |
| `features` | VARCHAR | Input features (typically JSON-formatted) |

**Example:**

```sql
-- Predict customer churn risk
SELECT customer_id,
       AI_PREDICT('churn_model', CONCAT('{"tenure":', tenure, ',"monthly_charge":', charge, '}')) AS risk
FROM customers;
```

**Notes:**
- Evaluates per row.
- Feature format depends on the target model's requirements.

**See Also:** [AI_CLASSIFY](#ai_classify), [AI_COMPLETE](#ai_complete)

---

### AI_TRANSLATE

**Synopsis:**

```sql
AI_TRANSLATE(model VARCHAR, text VARCHAR, target_language VARCHAR) → VARCHAR
```

**Description:** Translates the input text to the specified target language.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Model name |
| `text` | VARCHAR | Text to translate |
| `target_language` | VARCHAR | Target language (e.g., `'English'`, `'Chinese'`, `'French'`) |

**Example:**

```sql
-- Translate product descriptions
SELECT product_id,
       AI_TRANSLATE('llama3', description, 'English') AS description_en
FROM products
WHERE locale = 'zh-CN';
```

**Notes:**
- Evaluates per row.
- Target language is specified in natural language.

**See Also:** [AI_SUMMARIZE](#ai_summarize), [AI_COMPLETE](#ai_complete)

---

### AI_EMBED

**Synopsis:**

```sql
AI_EMBED(model VARCHAR, text VARCHAR) → VECTOR(N)
AI_EMBED(model VARCHAR, file FILE) → VECTOR(N) -- only for a binary-capable provider
```

**Description:** Generates a dimensioned vector embedding for the input. The output dimension is bound from the exact model capability and must match the destination VECTOR type.

On a dedicated MetaServer QUERY host, use a foreground SELECT with one
registered model name, one nonblank literal text input and an optional
output alias. The task admits up to 512 characters of text and requires
the current tenant's `USAGE_MODEL` grant. File inputs, table scans and
generated column writes require their own execution authority.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Registered embedding model name |
| `text` | VARCHAR | Text to embed |
| `file` | FILE (alternative) | FILE struct for multimodal embedding |

**Example:**

```sql
-- Generate text embedding
SELECT AI_EMBED('bge_m3', 'Introduction to machine learning') AS embedding;

-- Embed document content for similarity search
INSERT INTO articles (id, title, content, embedding)
SELECT id, title, content,
       AI_EMBED('bge_m3', content)
FROM raw_articles;

-- Binary embedding requires a provider that explicitly advertises IMAGE.
SELECT AI_EMBED('configured_binary_embedding',
       FILE_FROM_URL('https://media.example/image.jpg')) AS image_embedding;
```

**Notes:**
- Returns a first-class `VECTOR(N)`; dimension mismatch is rejected before execution
- For text input, uses `EmbeddingProvider.embedBatch()` for efficient batch processing
- The built-in OpenAI-compatible `/v1/embeddings` dialect is text-only; it never base64-encodes media as ordinary text
- FILE input requires a separately installed provider implementation that advertises the exact binary modality
- The model must be registered via `CREATE EMBEDDING MODEL`
- Executing the function requires `USAGE_MODEL` on that model name, read from the
  caller's current role grants; `MANAGE_MODEL` alone does not authorize invocation
- A name that is not registered fails with `AI-0001` rather than being reported as an
  unavailable Worker; see [Model Resolution and Failure Semantics](#model-resolution-and-failure-semantics)

**See Also:** [Vector Search](vector-search.md), [CREATE EMBEDDING MODEL](#create-embedding-model)

---

## Multimodal Functions

Multimodal functions process non-text data (images, documents, audio) using AI models that support the corresponding modalities.

### AI_DESCRIBE_IMAGE

**Synopsis:**

```sql
AI_DESCRIBE_IMAGE(model VARCHAR, file FILE) → VARCHAR
```

**Description:** Generates a natural language description of an image. Requires a model that supports the IMAGE modality.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Vision-capable model name |
| `file` | FILE | Image file (JPEG, PNG, WebP, etc.) |

**Example:**

```sql
SELECT id, AI_DESCRIBE_IMAGE('gpt-4o', photo) AS description
FROM product_photos;
```

**Notes:**
- The model must support IMAGE modality; document and audio FILE inputs are rejected
  even when the same model supports those modalities
- The FILE MIME type must be enabled by the Worker allowlist and accepted by the selected provider dialect
- The built-in OpenAI chat-completions dialect accepts governed `image/*` content and verifies the declared size and SHA-256 before transmission

**See Also:** [AI_OCR](#ai_ocr), [FILE_FROM_URL](#file_from_url)

---

### AI_PARSE_DOCUMENT

**Synopsis:**

```sql
AI_PARSE_DOCUMENT(model VARCHAR, file FILE) → VARCHAR
```

**Description:** Extracts and structures document content into text. The built-in
implementation requires an `openai-responses` model with DOCUMENT modality and
sends governed bytes as an `input_file` data URL; the chat-completions dialect is
rejected.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Document-capable model name |
| `file` | FILE | Document file (PDF, DOCX, etc.) |

**Example:**

```sql
-- Parse PDF documents
SELECT doc_id, AI_PARSE_DOCUMENT('gpt-4o', document_file) AS parsed_text
FROM contracts;
```

**Notes:**
- The built-in Responses dialect admits PDF, DOCX, PPTX, plain text, and Markdown;
  the Worker FILE MIME allowlist can narrow this set further
- The model must advertise DOCUMENT, including when parsing plain text or Markdown
  FILE values. Image-only chat models are not document providers.
- Raster images belong to AI_DESCRIBE_IMAGE or AI_OCR; audio and video inputs
  are not document inputs. The provider still determines its supported document MIME types.

**See Also:** [AI_DESCRIBE_IMAGE](#ai_describe_image), [AI_OCR](#ai_ocr)

---

### AI_TRANSCRIBE

**Synopsis:**

```sql
AI_TRANSCRIBE(model VARCHAR, file FILE) → VARCHAR
```

**Description:** Transcribes audio content to text. The built-in implementation
requires an `openai-transcription` model with exactly TEXT/AUDIO modalities and
uploads one governed FILE as multipart `/v1/audio/transcriptions`; audio is never
serialized as a chat image part.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Audio-capable model name |
| `file` | FILE | Audio file (MP3, WAV, OGG, FLAC) |

**Example:**

```sql
-- Transcribe meeting recordings
SELECT meeting_id, AI_TRANSCRIBE('whisper', audio_file) AS transcript
FROM recordings;
```

**Notes:**
- Supported audio formats: MP3, WAV, OGG, FLAC
- The model must support AUDIO modality and configure `max-batch-size = 1`

**See Also:** [AI_SUMMARIZE](#ai_summarize), [FILE_FROM_URL](#file_from_url)

---

### AI_OCR

**Synopsis:**

```sql
AI_OCR(model VARCHAR, file FILE) → VARCHAR
```

**Description:** Performs Optical Character Recognition on an image, extracting text content. The selected model must support IMAGE input.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `model` | VARCHAR | Vision-capable model name |
| `file` | FILE | Image file containing text |

**Example:**

```sql
-- Extract text from scanned documents
SELECT doc_id, AI_OCR('gpt-4o', scan_image) AS extracted_text
FROM scanned_documents;

-- OCR on a remote image
SELECT AI_OCR(
    'gpt-4o',
    FILE_FROM_URL('https://media.example/receipt.jpg')) AS receipt_text;
```

**Notes:**
- The model argument is mandatory; Pangrova does not silently select a default model
- The FILE MIME type must be enabled by the Worker allowlist and accepted by the provider dialect
- AI_OCR requires an image FILE (including rasterized document scans).
  For PDF or other supported document formats, use AI_PARSE_DOCUMENT.

**See Also:** [AI_DESCRIBE_IMAGE](#ai_describe_image), [AI_PARSE_DOCUMENT](#ai_parse_document)

---

## File Helper Functions

The FILE type is a struct (ROW type) representing an external file reference using the claim-check pattern.

**FILE struct fields:**

| Field | Type | Description |
|-------|------|-------------|
| `uri` | VARCHAR | Opaque governed `pangrova-blob://v2/...` identity; physical storage URI is never exposed |
| `mime_type` | VARCHAR | MIME content type |
| `size` | BIGINT | File size in bytes |
| `checksum` | VARCHAR | SHA-256 checksum |
| `created_at` | TIMESTAMP | Creation timestamp |

### FILE_FROM_URL

**Synopsis:**

```sql
FILE_FROM_URL(url VARCHAR) → FILE
```

**Description:** Imports an allowlisted HTTPS object into the governed durable FILE store, verifies its bounded content and returns an opaque immutable reference.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `url` | VARCHAR | HTTPS URL whose exact host is present in the Worker allowlist |

**Example:**

```sql
-- Import an allowlisted HTTPS object
SELECT FILE_FROM_URL('https://media.example/images/photo.jpg') AS photo;

-- Insert with FILE reference
INSERT INTO documents (id, attachment)
VALUES (1, FILE_FROM_URL('https://media.example/docs/contract.pdf'));
```

**Notes:**
- Only HTTPS is accepted; private/link-local destinations, redirects, DNS rebinding, oversized bodies and disallowed MIME types fail closed
- MIME, size and SHA-256 are verified before the FILE identity is returned

**See Also:** [FILE_FROM_BYTES](#file_from_bytes), [AI_DESCRIBE_IMAGE](#ai_describe_image)

---

### FILE_FROM_BYTES

**Synopsis:**

```sql
FILE_FROM_BYTES(content VARBINARY, mime_type VARCHAR) → FILE
```

**Description:** Creates a FILE struct from raw byte content. Generates a content-addressable URI using SHA-256 hash of the content.

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `content` | VARBINARY | Raw file content |
| `mime_type` | VARCHAR | MIME type (e.g., `'image/png'`, `'application/pdf'`) |

**Example:**

```sql
-- Create FILE from inline bytes
SELECT FILE_FROM_BYTES(X'68656C6C6F', 'text/plain') AS text_file;
```

**Notes:**
- URI is generated as a content-addressable reference using SHA-256 hash
- Useful for programmatically constructed file content

**See Also:** [FILE_FROM_URL](#file_from_url)

---

## Model Resolution and Failure Semantics

Every `AI_*` call resolves the SQL model name to exactly one active Worker deployment before any
fragment is dispatched. The resolution can fail for four distinct reasons, and they are deliberately
reported as different conditions so that a caller can tell a fixable deployment gap apart from a
query that must be rewritten:

| Condition | Error | Retryable by the caller? | Resolution |
|-----------|-------|--------------------------|------------|
| The caller lacks `USAGE_MODEL` on the model name | authorization denial | No | Grant `USAGE_MODEL` to a role held by the caller |
| The model name is absent from the embedding catalog | `AI-0001` | No | `CREATE EMBEDDING MODEL` for that name, or reference a registered model |
| The Coordinator has no embedding catalog wired | `AI-0009` | No | Configure the AI control-plane store for the Coordinator |
| No active Worker advertises the exact model and capability, or several disagree on its identity | no-available-worker failure | Yes, once the topology converges | Wait for or start a Worker that advertises the model; reconcile mismatched deployments |

The last class is the only one the engine treats as transient: dispatch may be rescheduled onto a
Worker that appears later. The first three are permanent for the life of the query, so they are never
reported as worker absence — retrying a fragment cannot register a model or grant a privilege.

The catalog and the Worker inventory are both required and neither implies the other. A model can be
registered through `CREATE EMBEDDING MODEL` while no running Worker advertises that deployment, and a
Worker can advertise a model the caller is not allowed to use.

## Embedding Model DDL

Embedding models must be registered before use with `AI_EMBED` or auto-embedding columns.

### CREATE EMBEDDING MODEL

Set `embedding.enabled: true` on an authenticated MetaServer QUERY
Coordinator with tenant isolation. The registry is disabled by default. Configure the matching deployment on each eligible
Worker before creating the model. For asynchronous generated columns,
set `indexing.enabled: true`, `indexing.commit-listener.enabled: true`
and `indexing.base-path` on the Coordinator. Use a maintenance-capable
Coordinator and an artifact root accessible to the Workers. A generated
page requests a 1 GiB memory grant. A Worker must have this much
unreserved memory for the scheduler to dispatch that page. Grant
`MANAGE_MODEL` for DDL and `USAGE_MODEL` to callers that invoke the model.

**Synopsis:**

```sql
CREATE EMBEDDING MODEL model_name (
    provider = 'provider_type',
    endpoint = 'endpoint_url',
    dimension = dimension_value
    [, authentication = 'bearer' | 'none']
    [, api_key_secret = 'env://MODEL_TOKEN']
    [, max_batch_size = batch_size]
    [, max_requests_per_second = rate_limit]
    [, query_prefix = 'prefix']
    [, document_prefix = 'prefix']
);
```

**Description:** Registers a new embedding model configuration in the catalog.

**Parameters:**

| Property | Type | Required | Description |
|----------|------|----------|-------------|
| `provider` | VARCHAR | Yes | Provider type (e.g., `'openai-compatible'`) |
| `endpoint` | VARCHAR | Yes | HTTPS URL; anonymous HTTP is allowed only for a loopback endpoint |
| `dimension` | INTEGER | Yes | Output vector dimensionality |
| `authentication` | VARCHAR | No | `bearer` (default) or explicit `none` |
| `api_key_secret` | VARCHAR | For bearer | Opaque `scheme://key` secret reference, prohibited with `authentication = 'none'` |
| `max_batch_size` | INTEGER | No | Maximum batch size for embedding requests |
| `max_requests_per_second` | INTEGER | No | Rate limit (requests per second) |
| `query_prefix` | VARCHAR | No | Prefix prepended to query text |
| `document_prefix` | VARCHAR | No | Prefix prepended to document text |

**Example:**

```sql
CREATE EMBEDDING MODEL bge_m3 (
    provider = 'openai-compatible',
    endpoint = 'http://localhost:11434/v1/embeddings',
    dimension = 1024,
    authentication = 'none',
    max_batch_size = '64',
    max_requests_per_second = '100'
);
```

**Notes:**
- Requires `MANAGE_MODEL` on the named model
- Model names must be unique within the active tenant
- Credentials are stored as opaque secret references (never plaintext)
- Bearer-authenticated endpoints must use HTTPS; explicit unauthenticated HTTP is limited to literal loopback hosts.

---

### ALTER EMBEDDING MODEL

**Availability:** Available through the Coordinator metadata statement path.
Requires `MANAGE_MODEL` on the named model.

**Synopsis:**

```sql
ALTER EMBEDDING MODEL model_name SET (
    expected_version = integer,
    property = value [, ...]
);
```

**Description:** Creates the next catalog revision using optimistic concurrency. The
`expected_version` property is mandatory. Before persisting the revision, the Coordinator
requires one active Worker deployment whose exact embedding contract matches the updated
endpoint, secret reference, prefixes and serving limits. The catalog update atomically stores
both the incremented revision and that deployment's version/signature fence. A stale version or
missing/mismatched deployment fails without changing the current revision.

Mutable properties are `endpoint`, `api_key_secret`, `max_batch_size`,
`max_requests_per_second`, `query_prefix`, and `document_prefix`. Provider and vector dimension
are immutable; replace the model under a new name to change either.

**Example:**

```sql
ALTER EMBEDDING MODEL bge_m3 SET (
    expected_version = 0,
    endpoint = 'http://localhost:11435/v1/embeddings',
    max_batch_size = '128'
);
```

---

### Managed Iceberg declarations

A managed Iceberg `CREATE TABLE` with an `ASYNC` embedding column requires
`CREATE_TABLE` on the schema and `USAGE_MODEL` for each model. The target must
be nullable and match the registered vector dimension. A concurrent model
replacement or grant revocation can reject publication. Creating the table
records its dependencies without invoking inference. Ordinary writes and CDC
commits cannot advance the head of this generated table. Generated writes
require separate execution authority.

### DROP EMBEDDING MODEL

**Synopsis:**

```sql
DROP EMBEDDING MODEL model_name [CASCADE];
```

**Description:** Both forms preserve the registry and return `AI-0007` for an
existing model. An authorized manager can distinguish a managed Iceberg reference
from incomplete dependency coverage. Other connectors can own declarations
outside this index. The response omits table names and counts.

**Example:**

```sql
-- Both forms currently fail closed with AI-0007
DROP EMBEDDING MODEL bge_m3;

DROP EMBEDDING MODEL bge_m3 CASCADE;
```

**Notes:**
- Both forms fail with `AI-0007` and retain the model record until dependency coverage
  and safe connector metadata updates are available for all affected tables
- Requires `MANAGE_MODEL` on the named model

---

### SHOW EMBEDDING MODELS

**Synopsis:**

```sql
SHOW EMBEDDING MODELS;
```

**Description:** Lists models in the current tenant for which the caller holds
`USAGE_MODEL`, ordered by name. The directory reads at most 64 models
in one snapshot. If the directory exceeds this bound or the read budget,
the command fails without returning a partial list.

The result columns, in order, are `name`, `provider`, `endpoint`, `dimension`,
`max_batch_size`, `version`, `deployment_version`, and `deployment_signature_sha256`.
The dimension, batch size, and model version are INTEGER; the other columns are
VARCHAR. An empty result has the same column types.

**Example:**

```sql
SHOW EMBEDDING MODELS;
```

---

## Native AI Model DDL

Native `AI_COMPLETE` and `MULTIMODAL` models use the same `MODEL` privileges and
exact Worker deployment fence as embedding models. The model catalog stores the
kind, provider route, upstream model identity, capability set, generation limits
and deployment signature; credentials remain opaque secret references.

### CREATE AI MODEL

**Synopsis:**

```sql
CREATE AI MODEL model_name (
    kind = 'AI_COMPLETE' | 'MULTIMODAL',
    provider = 'provider_type',
    endpoint = 'endpoint_url',
    model = 'upstream_model',
    capabilities = 'capability[,capability...]',
    max_output_tokens = integer
    [, max_media_bytes = integer]
    [, authentication = 'bearer' | 'none']
    [, api_key_secret = 'env://MODEL_TOKEN']
    [, max_batch_size = batch_size]
    [, max_requests_per_second = rate_limit]
);
```

**Description:** Registers a new native AI model configuration at version zero after
binding it to one active Worker deployment whose advertised capability, limits and
deployment identity match the request. `MULTIMODAL` requires a positive
`max_media_bytes`; `AI_COMPLETE` must not declare a non-zero media-byte limit.
Capabilities are canonicalized from the comma-separated list. When
`max_batch_size` is omitted, the selected Worker deployment's advertised batch
limit is recorded; `max_requests_per_second` defaults to `100`.

**Example:**

```sql
CREATE AI MODEL chat_model (
    kind = 'AI_COMPLETE',
    provider = 'openai-compatible',
    endpoint = 'https://models.example.test/v1/chat/completions',
    model = 'chat-model-v1',
    capabilities = 'json-output,text-generation',
    max_output_tokens = 1024,
    api_key_secret = 'vault://chat-key',
    max_batch_size = 16,
    max_requests_per_second = 50
);
```

**Notes:**
- Requires `MANAGE_MODEL` on the named model and an authenticated tenant member
- Model names are unique across embedding, `AI_COMPLETE` and `MULTIMODAL` kinds in one tenant
- A registered model cannot change kind, provider, upstream model identity, capabilities or media/output limits by `ALTER`

### ALTER AI MODEL

**Synopsis:**

```sql
ALTER AI MODEL model_name SET (
    expected_version = integer,
    property = value [, ...]
);
```

**Description:** Creates the next catalog revision with optimistic concurrency and a
new exact Worker deployment fence. `expected_version` is mandatory. Mutable
properties are `endpoint`, `api_key_secret`, `max_batch_size` and
`max_requests_per_second`. A stale version, missing deployment or mismatched
advertised contract leaves the current revision unchanged.

**Example:**

```sql
ALTER AI MODEL chat_model SET (
    expected_version = 0,
    endpoint = 'https://models.example.test/v1/chat-v2',
    max_batch_size = 8
);
```

---

## Auto-Embedding (Generated Columns)

Generated embedding values use the durable artifact materialization path.

### Syntax

```sql
CREATE TABLE table_name (
    id BIGINT,
    content VARCHAR,
    embedding VECTOR(dim) GENERATED ALWAYS AS (
        ai_embed('model_name', source_col1 [, source_col2, ...])
    ) EMBEDDING MODE { SYNC | ASYNC }
);
```

**Modes:**

| Mode | Behavior |
|------|----------|
| `SYNC` | Rejected until generated NEW/action expressions pass the real Worker write and atomic SDK commit acceptance gates. |
| `ASYNC` | Admitted Iceberg writes create snapshot-pinned durable artifact work; Native builds immutable vector/row-locator objects and publication is fenced and atomic. Paimon generated writes are currently rejected because the SDK lacks a verified atomic declaration-and-snapshot fence. |

Insert using an explicit list of ordinary target columns. Generated targets cannot
be assigned explicitly, even with a NULL placeholder. The Planner's shared SQL/AST
mutation conversion prepares typed NEW/action `AI_EMBED` expressions before
security policies, but this does not enable SYNC: its DDL and write-admission guards
remain in place until the actual Worker write and atomic SDK commit are accepted.
Ordered multi-source concatenation propagates NULL. The Native generated-value
segment-v2 sink retains NULL validity and the exact physical row locator; the
overlay restores SQL NULL, not a zero embedding. Java/Native use one format and
capability version, rejecting old sidecars instead of guessing their semantics.
The actual SQL/queue/provider/SELECT NULL acceptance test is still pending, so
Native component tests alone do not establish end-to-end NULL support.

**Example:**

```sql
-- ASYNC lifecycle syntax; public result visibility is not yet end-to-end qualified
CREATE TABLE products (
    id BIGINT,
    description VARCHAR,
    image_vec VECTOR(512) GENERATED ALWAYS AS (
        ai_embed('configured_text_embedding', description)
    ) EMBEDDING MODE ASYNC
);
```

**Notes:**
- The expression and model bind to an exact `VECTOR(N)` output contract.
- Work is keyed by source snapshot and fenced generation; the Coordinator does
  not scan rows or calculate embeddings.
- Visibility follows immutable artifact generation publication, not an
  in-process background queue.
- FULL reads use the current SDK declaration; time travel requires the exact
  pinned declaration, including evidence of no generated columns. Paimon stores
  declaration properties with its schema revisions. Iceberg uses immutable
  snapshot-summary evidence or the verified snapshot-creation metadata chain.
  If that history has expired or is unavailable, the historical read fails with
  an explicit unsupported-operation error rather than using current properties
  or silently reading a former generated column as ordinary data.
- End-to-end generated-column query visibility is not yet accepted. The READ-level
  query overlay and shared protected historical-schema verification are wired, but
  the public SQL/provider-result regression has not yet run. Verified Iceberg
  JDBC/Hadoop operations check the frozen declaration at the actual SDK commit
  boundary; unsupported backends are rejected. Lance dataset reads now derive
  physical positions from validated SDK fragment/row addresses, but final
  Native/Java gates and public SQL visibility acceptance are pending. Dataset
  manifest partitions are not interchangeable with physical-file byte ranges.

**See Also:** [ALTER TABLE BACKFILL COLUMN](#alter-table-backfill-column), [Vector Search](vector-search.md)

---

## Backfill Operations

In ASYNC mode a committed write schedules generation for the declared
columns. The Coordinator uses the original writer's authorization and the
exact source snapshot when preparing the protected query. Each later commit
has its own source snapshot and generation.

For a deterministic text embedding model, operators can opt in to exact batch
reuse with [Worker model settings](../../configuration/worker.md). Set
`worker.ai.models.<id>.provider-revision-sha256` to the digest of the immutable
provider revision and `worker.ai.models.<id>.generated-embedding-reuse` to
`true`. Keep reuse off for a mutable endpoint or when retaining vectors in
Worker memory is unsuitable. The operator must verify which revision the
endpoint serves. The setting is an operator deployment declaration, not an
independent verification of model weight bytes; the generic HTTP provider does
not open or inspect model artifacts. Both settings affect the model signature,
so update the deployment and its admitted model identity together.

Each generation still scans the protected snapshot, assigns its own row
positions and writes its own sidecars. A Worker can skip a provider call when
the complete ordered batch of nonempty `DOCUMENT` text matches an audited
result from another generation and snapshot. The tenant, principal, roles,
policy, column definition, source object ID and model deployment must match.
Changes to these inputs or to batch boundaries require a new call. A hit
consumes the new task's logical input allowance and records
`generatedEmbeddingReuse=exact` without counting an HTTP send.

Reuse is local to one Worker AI service. It keeps vector outputs and digests
for up to 4,096 batches with an 8 MiB accounting limit. Entries become
ineligible after five minutes and are evicted on access. A restart or a task
assigned to another Worker can require recomputation. Existing snapshot
retention, cancellation and publication checks still apply.

### ALTER TABLE BACKFILL COLUMN

`ALTER TABLE table_name BACKFILL COLUMN column_name` resumes the current
asynchronous generation after an explicit `CANCEL BACKFILL`. Run it as the
original principal with ALTER and the original source and model permissions.
Wait for in-flight work to drain. The original snapshot must still be retained.

The result is `resumed_jobs = 1` for a resumed generation or `0` if the
current generation is already queued, running, ready to publish or published.
Completed pages remain intact. Outstanding pages keep their original inputs
and remaining attempt budgets. Missing, failed or released generations cannot
be resumed. A row filter, batch size or concurrency override is rejected.

### CANCEL BACKFILL

`CANCEL BACKFILL ON table_name COLUMN column_name` requires ALTER permission
and returns `cancelled_jobs`. It applies to cancellable jobs for the current
tenant, principal and generated column. A completed publication remains
visible and cancelling it returns zero.

### SHOW BACKFILL STATUS

`SHOW BACKFILL STATUS ON table_name` requires SELECT and unfiltered metadata
access. Each row identifies the caller's current target generation by
`column_name` and `source_snapshot` and reports `state`, `expected_pages`,
`completed_pages` and `updated_at`. A completed page count alone does not
prove publication. Check for `PUBLISHED` at the expected source snapshot.

For current boundaries, see [Auto-Embedding](#auto-embedding-generated-columns) and [AI_EMBED](#ai_embed).

---

## Configuration

### Inference Endpoint Configuration

AI execution is disabled unless the Worker YAML declares an explicit authorization
policy and an exact versioned model under `worker.ai.models`. There is no implicit
localhost provider, default model, API-key literal, or JVM-system-property
credential fallback. Each model pins its provider dialect, upstream model ID,
version, endpoint, external secret reference, capabilities, modalities and hard
resource limits. See [Worker Configuration](../../configuration/worker.md#workerai).

### Embedding Configuration

The SQL [CREATE EMBEDDING MODEL](#create-embedding-model) statement records the
catalog contract. Execution additionally requires an exact compatible Worker
model descriptor and advertised capability. Built-in `openai-compatible`
embedding is text-only; binary embedding requires a provider that explicitly
implements that modality. The bound result is `VECTOR(N)` and a count, order,
dimension, non-finite-value, or model-version mismatch fails the whole batch.

Multimodal embedding is an extension contract for externally supplied,
explicitly installed provider adapters. The default product does not include
a model-specific multimodal embedding runtime or select a model. Providers
must declare the exact supported input modalities, vector dimension,
deployment identity and bounded resource/egress policy. FILE media inputs
must use the governed loader; a raw storage URI or generated caption is not
equivalent to actual image embedding. An external model name alone does not
establish immutable weights, document/query compatibility, or retrieval
quality. Indexed model-query retrieval requires separately qualified exact
producer/query provenance.

### FILE Storage Configuration

`FILE_FROM_BYTES` and `FILE_FROM_URL` publish through the governed Worker FILE
runtime. Configure a supported governed FILE backend (local, S3, or OSS as documented for this runtime), local staging directory, external capability-key secret reference,
encryption policy, byte limits and MIME allowlist. `FILE_FROM_URL` accepts HTTPS
only and also requires an exact host allowlist; internal storage URLs are never
returned or accepted as SQL values. SQL sees only checksum-bound opaque
`pangrova-blob://v2/...` references. See
[Worker Configuration](../../configuration/worker.md#workeraifile).

---

## Cross-References

| Topic | Guide |
|-------|-------|
| Vector distance functions & search | [Vector Search](vector-search.md) |
| Data types (VECTOR, FILE) | [VECTOR](../../data-types/ai-native/vector.md) · [FILE](../../data-types/ai-native/file.md) |
| SQL DDL for tables with vector columns | [DDL](../ddl.md) |
| Client connectivity | [REST API](../../getting-started/clients/rest-api.md) |
