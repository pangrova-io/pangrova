"""Plan and run exact incremental derivations from versioned source and recipe identities.

This external application example does not grant data access or publish a Dataset.
It consumes the application's existing authorized input, computation and output
operations; only exact attested previous outputs can be reused.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
import hashlib
import heapq
import json
from math import isfinite
from time import monotonic
from pathlib import Path
import re


_MAX_MANIFEST_BYTES = 4 * 1024 * 1024
_MAX_JOBS = 10_000
_MAX_DEPENDENCIES = 32
_MAX_BYTE_BUDGET = 64 * 1024 * 1024


def _identity(value):
    return type(value) is str and re.fullmatch("[A-Za-z0-9_.:-]{1,160}", value) is not None


def _sha256(value):
    return type(value) is str and re.fullmatch("[0-9a-f]{64}", value) is not None


def _digest(value):
    payload = json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("ascii")).hexdigest()


def _parse_sources(sources):
    if type(sources) is not dict or len(sources) > _MAX_JOBS:
        raise ValueError("Expected a bounded map of exact source identities")
    for identifier, source in sources.items():
        if (not _identity(identifier) or type(source) is not dict
                or set(source) != {"snapshot", "calibration", "label", "grant_policy", "bytes_sha256"}
                or not all(_identity(source[field]) for field in ("snapshot", "calibration", "label", "grant_policy"))
                or not _sha256(source["bytes_sha256"])):
            raise ValueError("Source requires exact data, label, calibration and grant policy versions")
    return sources


def _parse_jobs(jobs, sources):
    if type(jobs) is not dict or not 1 <= len(jobs) <= _MAX_JOBS or set(jobs) & set(sources):
        raise ValueError("Expected a bounded number of derivations with distinct source/operation IDs")
    for identifier, job in jobs.items():
        if (not _identity(identifier) or type(job) is not dict
                or set(job) != {"producer_version", "recipe_sha256", "output_schema_sha256", "inputs"}
                or not _identity(job["producer_version"])
                or not all(_sha256(job[field]) for field in ("recipe_sha256", "output_schema_sha256"))
                or type(job["inputs"]) is not dict or not 1 <= len(job["inputs"]) <= _MAX_DEPENDENCIES
                or not all(_identity(role) and _identity(source) and (source in sources or source in jobs)
                           for role, source in job["inputs"].items())):
            raise ValueError("Derivation requires bounded, known input roles and the exact recipe/schema identity")
    return jobs


def _topology(jobs):
    upstreams = {name: {vertex for vertex in job["inputs"].values() if vertex in jobs}
                 for name, job in jobs.items()}
    try:
        TopologicalSorter(upstreams).prepare()
    except CycleError as cyclic:
        raise ValueError("Derivation manifest contains a dependency cycle") from cyclic
    dependents = defaultdict(list)
    for job, parents in upstreams.items():
        for parent in parents:
            dependents[parent].append(job)
    ready = [job for job, parents in upstreams.items() if not parents]
    heapq.heapify(ready)
    while ready:
        done = heapq.heappop(ready)
        yield done
        for dependent in dependents[done]:
            upstreams[dependent].remove(done)
            if not upstreams[dependent]:
                heapq.heappush(ready, dependent)


def _parse_prior(prior):
    if type(prior) is not dict or len(prior) > _MAX_JOBS:
        raise ValueError("Expected a bounded map of prior verified outputs")
    for name, item in prior.items():
        if (not _identity(name) or type(item) is not dict
                or set(item) != {"transcript_sha256", "output_sha256", "verified"}
                or not _sha256(item["transcript_sha256"]) or not _sha256(item["output_sha256"])
                or type(item["verified"]) is not bool):
            raise ValueError("Malformed previous derivation receipt")
    return prior


def _source_roots(sources):
    return {name: _digest({"role": "source", "id": name, "source": source})
            for name, source in sources.items()}


def _transcript(name, job, sources, outputs):
    exact = {role: sources[child] if child in sources else outputs[child]
             for role, child in job["inputs"].items()}
    return _digest({"job": name, "recipe": job, "exact_inputs": exact})


def _derived_identity(name, transcript, output_digest):
    return _digest({"role": "derived", "job": name, "transcript": transcript, "bytes_sha256": output_digest})


def plan(sources, jobs, previous):
    sources = _parse_sources(sources)
    jobs = _parse_jobs(jobs, sources)
    previous = _parse_prior(previous)
    source_roots = _source_roots(sources)
    established = {}
    plan_rows = []
    for name in _topology(jobs):
        job = jobs[name]
        unresolved = [child for child in job["inputs"].values() if child in jobs and child not in established]
        transcript = None
        if not unresolved:
            transcript = _transcript(name, job, source_roots, established)
        cached = previous.get(name)
        if (transcript is not None and cached is not None and cached["verified"]
                and transcript == cached["transcript_sha256"]):
            established[name] = _derived_identity(name, transcript, cached["output_sha256"])
            plan_rows.append({"id": name, "action": "REUSE", "transcript_sha256": transcript,
                              "output_sha256": cached["output_sha256"]})
        else:
            plan_rows.append({"id": name, "action": "RECOMPUTE", "transcript_sha256": transcript,
                              "wait_for": sorted(set(unresolved))})
    return {"plan_version": 1,
            "candidate_sha256": _digest({"sources": sources, "jobs": jobs}),
            "removed_outputs": sorted(set(previous) - set(jobs)),
            "derivations": plan_rows}


@dataclass(frozen=True)
class Execution:
    """Frozen execution evidence; publishing remains a separate original owner operation."""

    candidate_sha256: str
    receipts: tuple[OutputReceipt, ...]
    removed_outputs: tuple[str, ...]
    input_manifests: frozenset[str]


@dataclass(frozen=True)
class OutputReceipt:
    """One exact resolved transcript and defensively verified output payload."""

    job: str
    action: str
    transcript_sha256: str
    output_sha256: str
    payload: bytes


def execute(sources, jobs, prior, *, authorize, read_source, read_prior, compute, max_bytes):
    """Run a bounded exact DAG through existing authorized application operations.

    authorize(source_id, source_identity) must recheck the original reader/grant
    and raise on failure. read_source and read_prior must use exact immutable
    versioned reads and honor the provided byte limit. compute(job_id, recipe,
    role_inputs, remaining_bytes) must invoke the registered exact operation
    and validate its pinned output schema. No arguments convey write permission.
    """
    sources = {name: source.copy() for name, source in _parse_sources(sources).items()}
    jobs = {name: {**job, "inputs": job["inputs"].copy()}
            for name, job in _parse_jobs(jobs, sources).items()}
    prior = {name: receipt.copy() for name, receipt in _parse_prior(prior).items()}
    if type(max_bytes) is not int or not 1 <= max_bytes <= _MAX_BYTE_BUDGET:
        raise ValueError("Execution requires an explicit bounded byte budget")
    source_roots = _source_roots(sources)
    materialized = {}
    established = {}
    receipts = []
    used = 0

    def checked(payload, expected=None):
        nonlocal used
        if type(payload) is not bytes or len(payload) > max_bytes - used:
            raise ValueError("Derivation returned non-bytes or exhausted the byte budget")
        digest = hashlib.sha256(payload).hexdigest()
        if expected is not None and digest != expected:
            raise ValueError("Exact derivation source or reusable output differs from its proof")
        used += len(payload)
        return payload, digest

    def authorize_inputs():
        for name in sorted(sources):
            authorize(name, sources[name].copy())

    authorize_inputs()
    for name in _topology(jobs):
        job = jobs[name]
        transcript = _transcript(name, job, source_roots, established)
        cached = prior.get(name)
        if cached and cached["verified"] and cached["transcript_sha256"] == transcript:
            payload, digest = checked(read_prior(name, cached.copy(), max_bytes - used), cached["output_sha256"])
            action = "REUSE"
        else:
            bindings = {}
            for role, child in sorted(job["inputs"].items()):
                if child in sources and child not in materialized:
                    source = sources[child]
                    materialized[child], _ = checked(read_source(child, source.copy(), max_bytes - used),
                                                      source["bytes_sha256"])
                bindings[role] = materialized[child]
            exact_job = {**job, "inputs": job["inputs"].copy()}
            payload, digest = checked(compute(name, exact_job, bindings, max_bytes - used))
            action = "RECOMPUTE"
        materialized[name] = payload
        established[name] = _derived_identity(name, transcript, digest)
        receipts.append(OutputReceipt(name, action, transcript, digest, payload))
    authorize_inputs()
    input_manifests = frozenset(sources[child]["snapshot"] for job in jobs.values()
                                for child in job["inputs"].values() if child in sources)
    return Execution(_digest({"sources": sources, "jobs": jobs}), tuple(receipts),
                     tuple(sorted(set(prior) - set(jobs))), input_manifests)


def verify_against_full(candidate, independent_full):
    """Compare same-version execution results before allowing downstream writes."""
    if not isinstance(candidate, Execution) or not isinstance(independent_full, Execution):
        raise ValueError("An incremental and an independently computed full execution are required")
    if (candidate.candidate_sha256 != independent_full.candidate_sha256
            or candidate.input_manifests != independent_full.input_manifests
            or any(value.action != "RECOMPUTE" for value in independent_full.receipts)
            or len(candidate.receipts) != len(independent_full.receipts)):
        raise ValueError("Full derivation must recompute the same entire frozen candidate")
    for left, right in zip(candidate.receipts, independent_full.receipts, strict=True):
        if (hashlib.sha256(left.payload).hexdigest() != left.output_sha256
                or (left.job, left.transcript_sha256, left.output_sha256, left.payload)
                != (right.job, right.transcript_sha256, right.output_sha256, right.payload)):
            raise ValueError("Incremental output diverges from the independent full derivation")
    return candidate


@dataclass(frozen=True)
class RetainedMediaDerivationSource:
    """A named interval within an already authorized exact Dataset declaration."""

    manifest: object
    member_id: str
    offset: int
    length: int


class RetainedMediaInputs:
    """Use the public original Dataset reader as the exact source for execution.

    The external application supplies its purpose/calibration/approval decision
    check; a Dataset media read must never be treated as authorizing a new use.
    """

    def __init__(self, client, bindings, require_policy):
        self._client = client
        self._bindings = dict(bindings)
        self._require_policy = require_policy

    def _binding(self, name, source):
        bound = self._bindings[name]
        if source["snapshot"] != bound.manifest.dataset.manifest_sha256:
            raise ValueError("Derivation source differs from its original Dataset release")
        return bound

    def authorize(self, name, source):
        from pangrova.dataset_external_media import discover_external_media

        bound = self._binding(name, source)
        self._require_policy(name, source)
        if discover_external_media(self._client, bound.manifest.dataset) != bound.manifest:
            raise ValueError("Current retained media root differs from the qualified derivation input")

    def read_source(self, name, source, limit):
        from pangrova.dataset_external_media import read_external_media_window

        bound = self._binding(name, source)
        if type(bound.length) is not int or not 1 <= bound.length <= limit:
            raise ValueError("Exact retained source exceeds the remaining work budget")
        # The SDK also checks every response's root, offsets, extent, hash and permissions.
        parts = []
        for index in range(0, bound.length, 65536):
            parts.append(read_external_media_window(
                self._client, bound.manifest, bound.member_id, offset=bound.offset + index,
                length=min(65536, bound.length - index)))
        return b"".join(parts)


def _prepare_publication(qualified_name, version, definition, incremental, independent_full):
    accepted = verify_against_full(incremental, independent_full)
    if (type(qualified_name) is not str or not all(re.fullmatch("[A-Za-z_][A-Za-z_0-9]{0,126}", value)
                                                 for value in qualified_name.split("."))
            or qualified_name.count(".") != 2 or type(version) is not int or not 1 <= version < 1 << 63):
        raise ValueError("Publication requires an exact qualified destination and positive version")
    if type(definition) is not dict or type(definition.get("external_media_derivation")) is not dict:
        raise ValueError("Publication requires an original exact staged derivation definition")
    expected = {row.job: row.output_sha256 for row in accepted.receipts}
    recipe = definition["external_media_derivation"]
    original = recipe.get("original")
    manifest = original.get("manifestSha256") if isinstance(original, dict) else None
    if not _sha256(manifest) or manifest not in accepted.input_manifests:
        raise ValueError("Prepared original Dataset was not an input to the qualified derivation")
    sources = definition.get("external_media")
    members = sources.get("members") if isinstance(sources, dict) else None
    if (recipe.get("outputMembers") != expected or type(members) is not list or len(members) != len(expected)
            or any(type(member) is not dict or type(member.get("memberId")) is not str
                   or type(member.get("objectSha256")) is not str for member in members)
            or {member["memberId"]: member["objectSha256"] for member in members} != expected):
        raise ValueError("Prepared staged output roster differs from the independently qualified execution")
    lengths = {row.job: len(row.payload) for row in accepted.receipts}
    for member in members:
        size = lengths[member["memberId"]]
        revision = member.get("object")
        # Equality of the object hash alone does not bind the bytes exposed by a media member.
        if (type(revision) is not dict or type(revision.get("sizeBytes")) is not int
                or revision["sizeBytes"] != size or type(member.get("offset")) is not int or member["offset"] != 0
                or type(member.get("length")) is not int or member["length"] != size):
            raise ValueError("Staged member must expose exactly the complete qualified output bytes")
    if (recipe.get("parametersSha256") != accepted.candidate_sha256
            or any(not _sha256(recipe.get(field)) for field in ("programSha256", "outputSchemaSha256"))):
        raise ValueError("Prepared recipe differs from the exact program, DAG parameters or schema evidence")
    # The SQL entry uses a quoted JSON literal. Escape the quote at the SQL layer only.
    encoded = json.dumps(definition, ensure_ascii=False, allow_nan=False, separators=(",", ":"), sort_keys=True)
    if len(encoded.encode("utf-8")) > _MAX_MANIFEST_BYTES:
        raise ValueError("Prepared Dataset definition exceeds the application manifest budget")
    release = _digest({"name": qualified_name, "version": version, "prepared_definition": encoded})
    return accepted, encoded, release


def _submit_publication(client, qualified_name, version, encoded, release):
    payload = encoded.replace("'", "''")
    client.execute_update(f"CREATE TRAINING DATASET {qualified_name} VERSION {version} AS '{payload}'",
                          idempotency_key=f"derive-create-{release}")
    client.execute_update(f"PUBLISH TRAINING DATASET {qualified_name} VERSION {version}",
                          idempotency_key=f"derive-publish-{release}")


def publish_verified_outputs(client, qualified_name, version, definition, incremental, independent_full):
    """Admit a prepared release through original SQL, never an alternate publication route.

    The existing authorized staged-write owner must already have persisted the
    complete output bytes. The server independently verifies the staged receipt,
    schema, exact input and authorization before publishing. Do not retry an
    ambiguous CREATE blindly.
    """
    accepted, encoded, release = _prepare_publication(qualified_name, version, definition,
                                                       incremental, independent_full)
    _submit_publication(client, qualified_name, version, encoded, release)
    return accepted


def _ordinary_media_readback(client, dataset, expected_members, expected_root=None, *, timeout=None):
    """Read only current original non-paged single-source metadata, not bytes."""
    from pangrova.dataset_external_media import ExternalMediaManifest, iter_external_media_selections

    if len(dataset.source_versions) != 1 or not expected_members or len(expected_members) > 128:
        raise ValueError("Only bounded original single-source non-paged external media is admitted")
    root = None
    confirmed = 0
    with closing(iter_external_media_selections(client, dataset, timeout=timeout)) as pages:
        for page in pages:
            if page.proof_format is not None or page.member_count is not None:
                raise ValueError("Paged or private derivation is outside the ordinary Stage receipt bridge")
            if root is None:
                root = page.media_root_sha256
            if (page.media_root_sha256 != root or (expected_root is not None and root != expected_root)
                    or tuple(page.members) != expected_members[confirmed:confirmed + len(page.members)]):
                raise ValueError("Current ordinary Dataset media root or members differ from the exact original")
            confirmed += len(page.members)
    if root is None or confirmed != len(expected_members):
        raise ValueError("Current ordinary Dataset media roster is incomplete")
    return ExternalMediaManifest(dataset, root, expected_members)


def _ordinary_destination_identity(definition):
    """The ordinary server declaration already requires these exact logical fields."""
    sources = definition.get("source_snapshots")
    schema = definition.get("schema")
    retention = definition.get("retention_until_epoch_ms")
    if (type(sources) is not dict or len(sources) != 1
            or any(type(name) is not str or len(name.split(".")) != 3
                   or any(not part.strip() for part in name.split("."))
                   or type(snapshot) is not str or re.fullmatch("[1-9][0-9]{0,18}", snapshot) is None
                   or int(snapshot) >= 1 << 63 for name, snapshot in sources.items())
            or type(schema) is not dict or not schema
            or any(type(name) is not str or not name.strip() or type(kind) is not str
                   or not kind.strip() for name, kind in schema.items())
            or type(retention) is not int or not 0 < retention <= 253402300799999):
        raise ValueError("Ordinary derived destination requires its exact single source, schema and retention")
    return sources, frozenset(schema), retention


def _original_stage_members(members, stage_intent):
    from pangrova.dataset_external_media import ExternalMediaMember
    from pangrova.dataset_media_declaration import canonical_declaration

    by_path = {item.source.relative_path: item for item in stage_intent.artifacts}
    if len(by_path) != len(members) or not 1 <= len(by_path) <= 128:
        raise ValueError("Stage receipts must cover each ordinary derived media member exactly once")
    used, physical, scopes, output_members = set(), set(), set(), []
    for member in members:
        # Retain the original canonical declaration contract and its strict
        # per-member limits. Provider scope/Stage-to-object mapping itself is
        # verified by the existing Coordinator/Worker, never client-imputed.
        canonical_declaration({"members": [member]})
        path = member["path"]
        artifact = by_path.get(path)
        obj = member["object"]
        alias = (obj["provider"], obj["scopeSha256"], obj["objectKey"], obj["versionId"])
        scopes.add((member["stageId"], member["stageRevision"], member["profileName"],
                    member["profileIncarnation"], member["profileRevision"],
                    obj["provider"], obj["scopeSha256"]))
        if (artifact is None or path in used or alias in physical
                or member["stageId"] != stage_intent.stage_id
                or obj["versionId"] != artifact.source.immutable_version_id
                or obj["sizeBytes"] != artifact.source.size_bytes or not artifact.source.size_bytes
                or member["objectSha256"] != artifact.content_sha256
                or member["offset"] != 0 or member["length"] != artifact.source.size_bytes):
            raise ValueError("Prepared ordinary derived artifact differs from the exact original Stage receipt")
        used.add(path)
        physical.add(alias)
        output_members.append(ExternalMediaMember(member["memberId"], member["offset"],
                                                member["length"], member["objectSha256"]))
    if len(scopes) != 1 or used != set(by_path):
        raise ValueError("All derived artifacts must share one exact original Stage/profile scope")
    output_members = tuple(sorted(output_members, key=lambda member: member.member_id.encode("utf-8")))
    if sum(member.length for member in output_members) > _MAX_BYTE_BUDGET:
        raise ValueError("Ordinary derived output exceeds the bounded original application work budget")

    return output_members


def publish_stage_verified_outputs(client, qualified_name, version, definition, incremental, independent_full,
                                   *, source_shard, original_media, stage_intent, verification_timeout=60):
    """Join known positive ordinary Stage receipts to the existing derivation publication.

    This additional application-side check applies only to the already
    supported bounded non-paged, single-original external-media contract.
    It does not grant a new use, authenticate a model or approval, recover
    an unknown CREATE/PUBLISH, or commit an application cursor.
    """
    from pangrova.dataset import SnapshotDatasetManifest
    from pangrova.dataset_client import get_snapshot_dataset_manifest
    from pangrova.dataset_external_media import ExternalMediaManifest, read_external_media_window
    from pangrova.integrations import PhysicalInputShard, StageOutputIntent, require_published_stage_output
    from pangrova.stage import StageClient

    if (type(verification_timeout) not in (int, float) or not isfinite(verification_timeout)
            or not 0 < verification_timeout <= 600):
        raise ValueError("Explicit bounded derived output readback timeout required")
    accepted, encoded, release = _prepare_publication(qualified_name, version, definition,
                                                       incremental, independent_full)
    # Freeze a detached exact definition before binding any network proof.
    if len(encoded.encode("utf-8")) > 1024 * 1024:
        raise ValueError("Derived definition exceeds the original Coordinator declaration limit")
    frozen = json.loads(encoded)
    recipe = frozen["external_media_derivation"]
    declaration = frozen["external_media"]
    if (not isinstance(stage_intent, StageOutputIntent) or not isinstance(source_shard, PhysicalInputShard)
            or not isinstance(original_media, ExternalMediaManifest)
            or not isinstance(source_shard.selection.manifest, SnapshotDatasetManifest)
            or original_media.dataset != source_shard.selection.manifest
            or original_media.proof_format is not None or original_media.member_count is not None
            or len(original_media.dataset.source_versions) != 1
            or frozen.get("read_strategy") != "SNAPSHOT"
            or set(declaration) != {"members"} or recipe.get("nativeGeneratedValue") is not None):
        raise ValueError("Only exact ordinary non-paged Stage-derived output may use this receipt bridge")
    target_sources, target_columns, target_retention = _ordinary_destination_identity(frozen)
    stage_intent.candidate.require_shard(source_shard)
    dataset = original_media.dataset
    original = recipe["original"]
    if ((original.get("catalog"), original.get("schema"), original.get("dataset"), original.get("version"),
         original.get("manifestSha256"), original.get("mediaRootSha256"))
            != (dataset.catalog, dataset.schema, dataset.name, dataset.version,
                dataset.manifest_sha256, original_media.media_root_sha256)
            or accepted.input_manifests != frozenset({dataset.manifest_sha256})
            or stage_intent.transform_sha256 != accepted.candidate_sha256):
        raise ValueError("Original input shard, lineage or verified transform differs from Stage output intent")

    output_members = _original_stage_members(declaration["members"], stage_intent)

    current = get_snapshot_dataset_manifest(client, dataset.catalog, dataset.schema, dataset.name, dataset.version)
    if current != dataset:
        raise ValueError("Current source release differs from the exact original input shard")
    if _ordinary_media_readback(client, current, original_media.members, original_media.media_root_sha256) != original_media:
        raise ValueError("Current ordinary derivative input differs from original retained media authority")
    require_published_stage_output(StageClient(client), stage_intent)

    # A known positive answer from each original SQL operation is required.
    # On ambiguity propagate the error; no hash of raw JSON is substituted for
    # the server-normalized definition and no automatic replay is attempted.
    _submit_publication(client, qualified_name, version, encoded, release)
    output = get_snapshot_dataset_manifest(client, *qualified_name.split("."), version)
    if output.schema_sha256 != recipe["outputSchemaSha256"] or frozenset(output.columns) != target_columns:
        raise ValueError("Current ordinary derived Dataset output schema differs from the verified recipe")
    # The output table may legitimately differ from the original read input.
    # Bind the readback to the submitted destination's exact source snapshots
    # and retention, not to a coincidentally matching media roster and schema.
    if {source.source_id: source.snapshot for source in output.source_versions} != target_sources:
        raise ValueError("Current ordinary derived Dataset source snapshots differ from the submitted destination")
    if output.retention_until_epoch_ms != target_retention:
        raise ValueError("Current ordinary derived Dataset retention differs from the submitted destination")
    deadline = monotonic() + verification_timeout
    retained = _ordinary_media_readback(client, output, output_members, timeout=verification_timeout)
    # Require the actual protected derived bytes, not just the output metadata
    # or an original Stage digest. This is bounded and uses the existing
    # authorization route; a denied or partial read cannot qualify the result.
    for member in retained.members:
        digest = hashlib.sha256()
        for offset in range(0, member.length, 65536):
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("Derived protected readback deadline exceeded")
            digest.update(read_external_media_window(
                client, retained, member.member_id, offset=offset,
                length=min(65536, member.length - offset), timeout=remaining))
        if digest.hexdigest() != member.object_sha256:
            raise ValueError("Protected derived bytes differ from independently verified complete output")
    if monotonic() >= deadline:
        raise TimeoutError("Derived protected readback deadline exceeded")
    # One final current-authority root observation; no cursor commit follows a
    # withdraw, changed root, or unavailable original authority.
    _ordinary_media_readback(client, output, output_members, retained.media_root_sha256,
                             timeout=deadline - monotonic())
    if monotonic() >= deadline:
        raise TimeoutError("Derived protected readback deadline exceeded")
    return accepted, retained


def publish_stage_verified_outputs_and_confirm(
        client, qualified_name, version, definition, incremental, independent_full, *,
        source_shard, original_media, stage_intent, checkpoint_store, previous, write, verification_timeout=60):
    """Known-success ordinary derivation and the existing local application CAS.

    The caller must have saved the exact original Stage output attempt already.
    No Dataset SQL recovery occurs here. Any uncertain SQL outcome, denied or
    incomplete output readback, or failed receipt callback leaves the original
    application progress unconfirmed; do not blindly call the operation again.
    The external publication cannot be rolled back by a local SQLite failure.
    Only the exact fresh positive observations are passed to the application
    transaction; this is not a cross-service commit or approval authority.
    """
    from pangrova.integrations import ApplicationCheckpoint, LocalCheckpointStore
    from pangrova.stage import StageClient

    if (not isinstance(checkpoint_store, LocalCheckpointStore)
            or not isinstance(previous, ApplicationCheckpoint) or not callable(write)):
        raise ValueError("Existing exact application checkpoint and receipt callback required")
    previous.require_shard(source_shard)
    if checkpoint_store.pending_stage_output(previous) != stage_intent:
        raise ValueError("Exact original durable Stage attempt required before derived publication")
    accepted, retained = publish_stage_verified_outputs(
        client, qualified_name, version, definition, incremental, independent_full,
        source_shard=source_shard, original_media=original_media, stage_intent=stage_intent,
        verification_timeout=verification_timeout)

    # The existing Stage owner performs a fresh exact terminal readback;
    # its local CAS rechecks both prior owner and durable pending intent.
    # No cursor is advanced by this callback until its transaction commits.
    confirmed = checkpoint_store.confirm_stage_output(
        previous, StageClient(client), stage_intent,
        lambda connection, output_key, status: write(connection, output_key, status, retained))
    return accepted, retained, confirmed


def _paged_media_readback(client, dataset, expected, root, remaining):
    """Compare each canonical page under current authority, never flatten a grant."""
    from pangrova.dataset_external_media import iter_external_media_selections

    pages = []
    count = sum(len(page) for page in expected)
    with closing(iter_external_media_selections(client, dataset, timeout=remaining())) as stream:
        for ordinal, page in enumerate(stream):
            if (ordinal >= len(expected) or page.proof_format != "dataset-proof-external-s3-v2"
                    or page.member_count != count or page.members != expected[ordinal]
                    or (root is not None and page.media_root_sha256 != root)):
                raise ValueError("Current paged media proof differs from the exact frozen roster")
            root = page.media_root_sha256
            pages.append(page)
    if len(pages) != len(expected):
        raise ValueError("Current paged media proof is incomplete")
    return tuple(pages)


def publish_paged_stage_verified_outputs(
        client, qualified_name, version, definition, declaration_pages, incremental, independent_full, *,
        source_shard, original_pages, stage_intent, reserve_publication, verification_timeout=60):
    """Publish one ordinary paged three-format derivation through the original owner.

    The caller supplies bounded exact protected source-page observations and the
    already-acknowledged output Stage intent. No Stage, approval, or Dataset
    write authority is created here. reserve_publication must atomically record
    the exact application-owned proposal before its first CREATE and return
    True only for that first attempt. Any uncertain mutation stops the operation;
    declaration progress alone cannot identify the full normalized SQL proposal.
    """
    from pangrova.dataset import SnapshotDatasetManifest
    from pangrova.dataset_client import get_snapshot_dataset_manifest
    from pangrova.dataset_external_media import ExternalMediaPageSelection, read_external_media_window
    from pangrova.dataset_media_declaration import (append_media_declaration, build_media_declaration,
                                                    canonical_declaration, publish_paged_media)
    from pangrova.integrations import PhysicalInputShard, StageOutputIntent, require_published_stage_output
    from pangrova.stage import StageClient

    if (type(verification_timeout) not in (int, float) or not isfinite(verification_timeout)
            or not 0 < verification_timeout <= 600):
        raise ValueError("Explicit bounded derived output readback timeout required")
    if (not callable(reserve_publication)
            or not isinstance(source_shard, PhysicalInputShard) or not isinstance(stage_intent, StageOutputIntent)
            or not isinstance(source_shard.selection.manifest, SnapshotDatasetManifest)
            or type(original_pages) is not tuple or not 1 <= len(original_pages) <= 16
            or any(not isinstance(page, ExternalMediaPageSelection) for page in original_pages)
            or type(declaration_pages) is not tuple or not 1 <= len(declaration_pages) <= 16):
        raise ValueError("Only bounded exact physical input and ordinary paged declarations are admitted")
    dataset = source_shard.selection.manifest
    input_root = original_pages[0].media_root_sha256
    input_count = sum(len(page.members) for page in original_pages)
    if (len(dataset.source_versions) != 3
            or {source.format for source in dataset.source_versions} != {"ICEBERG", "PAIMON", "LANCE"}
            or any(page.dataset != dataset or page.media_root_sha256 != input_root
                   or page.proof_format != "dataset-proof-external-s3-v2" or page.member_count != input_count
                   for page in original_pages)
            or len({member.member_id for page in original_pages for member in page.members}) != input_count):
        raise ValueError("Exact original ordinary three-format paged input is required")
    if type(definition) is not dict:
        raise ValueError("Prepared ordinary derived Dataset definition required")
    encoded = json.dumps(definition, ensure_ascii=False, allow_nan=False, separators=(",", ":"), sort_keys=True)
    if len(encoded.encode("utf-8")) > 1024 * 1024:
        raise ValueError("Derived definition exceeds the original Coordinator declaration limit")
    frozen = json.loads(encoded)
    recipe = frozen.get("external_media_derivation")
    header = frozen.get("external_media")
    if (type(header) is not dict or type(recipe) is not dict
            or set(recipe) != {"original", "supersedes", "programVersion", "programSha256", "parametersSha256",
                               "modelSha256", "outputSchemaSha256", "annotationApprovals", "outputDeclaration"}
            or recipe["modelSha256"] is not None or recipe["supersedes"] is not None
            or recipe["outputDeclaration"] != header
            or frozen.get("read_strategy") != "SNAPSHOT"):
        raise ValueError("Only the original one-level ordinary paged derivation recipe is admitted")
    target_sources, target_columns, retention = _ordinary_destination_identity(frozen)
    if set(target_sources) & {source.source_id for source in dataset.source_versions}:
        raise ValueError("Derived output must use an independent retained destination table")
    original = recipe["original"]
    if (type(original) is not dict or original != {
            "catalog": dataset.catalog, "schema": dataset.schema, "dataset": dataset.name,
            "version": dataset.version, "manifestSha256": dataset.manifest_sha256,
            "mediaRootSha256": input_root}):
        raise ValueError("Original paged derivation lineage differs from the exact input")

    # Use the original bounded execution/roster verifier for both declaration
    # layouts. The temporary inline view below is never sent to the server.
    declarations = tuple(json.loads(canonical_declaration(page)) for page in declaration_pages)
    if any(set(page) != {"members"} for page in declarations):
        raise ValueError("No managed publication or multi-source output association is qualified here")
    members = [member for page in declarations for member in page["members"]]
    inline = {**frozen, "external_media": {"members": members},
              "external_media_derivation": {**recipe, "outputMembers":
                  {member["memberId"]: member["objectSha256"] for member in members}}}
    accepted, _, _ = _prepare_publication(qualified_name, version, inline, incremental, independent_full)
    stage_intent.candidate.require_shard(source_shard)
    if (accepted.input_manifests != frozenset({dataset.manifest_sha256})
            or stage_intent.transform_sha256 != accepted.candidate_sha256):
        raise ValueError("Original paged lineage or verified transform differs from Stage output intent")
    output_members = _original_stage_members(members, stage_intent)
    expected_output = tuple(output_members[i:i + 8] for i in range(0, len(output_members), 8))
    deadline = monotonic() + verification_timeout

    def remaining():
        result = deadline - monotonic()
        if result <= 0:
            raise TimeoutError("Paged derived readback deadline exceeded")
        return result

    destination = tuple(qualified_name.split("."))
    with build_media_declaration(declarations) as prepared:
        if prepared.header != header:
            raise ValueError("Prepared paged declaration differs from its original root")
        current = get_snapshot_dataset_manifest(client, dataset.catalog, dataset.schema, dataset.name, dataset.version)
        if current != dataset:
            raise ValueError("Current source differs from the exact original paged input")
        expected_input = tuple(page.members for page in original_pages)
        if _paged_media_readback(client, current, expected_input, input_root, remaining) != original_pages:
            raise ValueError("Current original paged media differs from its qualified input")
        require_published_stage_output(StageClient(client), stage_intent)
        release = _digest({"name": qualified_name, "version": version, "prepared_definition": encoded})
        payload = encoded.replace("'", "''")
        if reserve_publication(release) is not True:
            raise ValueError("Original Dataset proposal already attempted; inspect only its durable receipt")
        try:
            client.execute_update(
                f"CREATE TRAINING DATASET {qualified_name} VERSION {version} AS '{payload}'",
                idempotency_key=f"derive-create-{release}", timeout=remaining())
            for ordinal, declaration, siblings in prepared.pages():
                append_media_declaration(client, *destination, version, header, ordinal, declaration, siblings,
                                         timeout=remaining())
            progress = publish_paged_media(client, *destination, version, header, timeout=remaining())
        except Exception:
            # No repeat mutation. Current public progress reveals the exact
            # root/count, but not the complete normalized SQL recipe. It is
            # deliberately not treated as proof that an uncertain CREATE ran.
            try:
                from pangrova.dataset_client import _version_path
                client._request_json("GET", _version_path(*destination, version) + "/external-media/declaration",
                                     timeout=remaining(), response_limit=8192)
            except Exception:
                pass
            raise
        if (progress["qualityRequired"] or progress["authorityCheckedPages"] != len(expected_output)
                or progress["derivedAuthority"]["inputPages"] != len(original_pages)
                or progress["derivedAuthority"]["predecessorPages"] != 0):
            raise ValueError("Original published paged proof differs from the qualified ordinary derivation")
    output = get_snapshot_dataset_manifest(client, *destination, version)
    if (output.schema_sha256 != recipe["outputSchemaSha256"] or frozenset(output.columns) != target_columns
            or {source.source_id: source.snapshot for source in output.source_versions} != target_sources
            or len(output.source_versions) != 1 or output.source_versions[0].format != "ICEBERG"
            or output.retention_until_epoch_ms != retention):
        raise ValueError("Current paged output differs from the exact independent Iceberg destination")
    retained = _paged_media_readback(client, output, expected_output, None, remaining)
    for page in retained:
        for member in page.members:
            digest = hashlib.sha256()
            for offset in range(0, member.length, 65536):
                digest.update(read_external_media_window(client, page, member.member_id, offset=offset,
                                                        length=min(65536, member.length - offset),
                                                        timeout=remaining()))
            if digest.hexdigest() != member.object_sha256:
                raise ValueError("Protected paged derived bytes differ from exact verified output")
    if _paged_media_readback(client, output, expected_output, retained[0].media_root_sha256, remaining) != retained:
        raise ValueError("Current paged output authority changed before confirmation")
    remaining()
    return accepted, retained


def publish_paged_stage_verified_outputs_and_confirm(
        client, qualified_name, version, definition, declaration_pages, incremental, independent_full, *,
        source_shard, original_pages, stage_intent, authority, previous, verification_timeout=60):
    """Join fresh paged readback to one original external application Stage CAS.

    The same authority's commit_verified_paged_stage_output is its original atomic transaction,
    including its derived Dataset receipt and candidate cursor. Its prior
    reserve_paged_publication atomically freezes one exact proposal before SQL.
    It must compare previous and the saved intent and proposal and return the exact committed candidate. No
    independent cursor or retry after an unknown CAS is permitted.
    """
    from pangrova.integrations import ApplicationCheckpoint, confirm_stage_output_with_authority
    from pangrova.stage import StageClient

    if (not isinstance(previous, ApplicationCheckpoint)
            or not callable(getattr(authority, "pending_stage_output", None))
            or not callable(getattr(authority, "commit_verified_paged_stage_output", None))
            or not callable(getattr(authority, "reserve_paged_publication", None))):
        raise ValueError("Original external application confirmation owner required")
    previous.require_shard(source_shard)
    if authority.pending_stage_output(previous) != stage_intent:
        raise ValueError("Exact original durable Stage attempt required before paged publication")
    proposal = None

    def reserve(release):
        nonlocal proposal
        if authority.reserve_paged_publication(previous, stage_intent, release) is not True:
            return False
        proposal = release
        return True

    accepted, retained = publish_paged_stage_verified_outputs(
        client, qualified_name, version, definition, declaration_pages, incremental, independent_full,
        source_shard=source_shard, original_pages=original_pages, stage_intent=stage_intent,
        reserve_publication=reserve, verification_timeout=verification_timeout)

    class Confirmation:
        def pending_stage_output(self, original):
            return authority.pending_stage_output(original)

        def commit_verified_stage_output(self, original, candidate, exact, status):
            return authority.commit_verified_paged_stage_output(original, candidate, exact, status, retained, proposal)

    confirmed = confirm_stage_output_with_authority(Confirmation(), previous, StageClient(client), stage_intent)
    return accepted, retained, confirmed


def _strict_pairs(pairs):
    output = {}
    for label, value in pairs:
        if label in output:
            raise ValueError("Ambiguous duplicate JSON declaration")
        output[label] = value
    return output


def _read(path):
    with path.open("rb") as stream:
        content = stream.read(_MAX_MANIFEST_BYTES + 1)
    if len(content) > _MAX_MANIFEST_BYTES:
        raise ValueError("Derivation manifest exceeds 4 MiB")
    return json.loads(content, object_pairs_hook=_strict_pairs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sources", required=True, type=Path)
    parser.add_argument("--jobs", required=True, type=Path)
    parser.add_argument("--verified-outputs", required=True, type=Path)
    args = parser.parse_args()
    result = plan(_read(args.sources), _read(args.jobs), _read(args.verified_outputs))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
