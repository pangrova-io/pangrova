# Review hard samples from exact external evaluation feedback

Create a dedicated, governed feedback table through the ordinary Pangrova
catalog path. Grant the evaluator write access only to that table. Keep it
separate from any training Dataset or authorization policy. For example:

```sql
CREATE TABLE lake.training.feedback (
    manifest_sha256 VARCHAR, media_root_sha256 VARCHAR, member_id VARCHAR, object_sha256 VARCHAR,
    evaluator_sha256 VARCHAR, policy_sha256 VARCHAR, evaluation_id VARCHAR,
    score_ppm BIGINT, review_requested BOOLEAN, feedback_sha256 VARCHAR
);
```

Using the public Python SDK, discover a pinned Dataset release and its external
media manifest. After the external evaluator has scored an authorized sample,
call `record_feedback(client, manifest, "lake.training.feedback", feedback)`.
Construct `ExternalFeedback` with the evaluator's **stable** evaluation UUID,
full model/build digest, policy digest and integer error score from 0 to
1,000,000. Set `review_requested=True` only when it needs a human decision.
Do not use an evaluation UUID to change the score of an already submitted
request. On an unknown acknowledgement, resume that exact request via the
original SQL journal and identical idempotency key; do not make up a new UUID.

Call `select_hard_samples(..., evaluator_sha256=..., policy_sha256=...,
minimum_ppm=..., limit=...)` to execute SQL, consume the actual Arrow Flight
result, and return only recognized exact original members. SQL separates
release/root/model/policy and omits logically conflicting repetitions of the
same evaluation identity. The client checks every result against its original
authorized member and object checksum; it does not return object paths,
credentials, or label contents. This is a bounded example, not a distributed
coverage or throughput claim. Give reviewers access to the selected Dataset and
original Stage independently.

Review corrections in your external tool. Submit the external annotation
checksum to the Dataset annotation-events API. A different authorized reviewer
may approve it. Reference the exact current approval in the next derived
Dataset recipe, re-run the existing quality checks, then publish and compare the
new exact immutable release to the previous authorized release. A score never
approves a label or grants access to original bytes.
