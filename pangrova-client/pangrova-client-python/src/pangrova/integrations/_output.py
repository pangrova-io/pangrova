"""Known-success ordinary Stage output preparation and exact readback.

The application owns positive FILE write evidence, its attempt marker and
input/transform identity. This is not a derived Dataset publication, a new
server-side authority, or recovery of an uncertain FILE write.
"""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass, field
from hashlib import sha256
from math import isfinite
from time import monotonic
from uuid import NAMESPACE_URL, UUID, uuid5

from ..dataset import DatasetReadError
from ..files import FileClient, FileLocation, FileRangeCheckpoint, FileSpace, FileVersion, MultipartReceipt
from ..stage import StageClient, StageImportRequest, StageSource
from ._checkpoint import ApplicationCheckpoint, _sha
from ._input import _identity


def consume_file(files, version, consume, *, checkpoint=None, commit=None, before_window=None, window_bytes=64 * 1024 * 1024):
    """Consume exactly the original current version in fresh bounded windows.

    The optional external commit callback receives a candidate only after
    a full window is consumed and the conditional read has closed. It owns
    the durable sink/offset transaction. Never advance on a partial window.
    """
    checkpoint = FileRangeCheckpoint.begin(version) if checkpoint is None else checkpoint
    if checkpoint.version != version:
        raise ValueError("Checkpoint must refer to the original FILE version")
    if version.size == 0:
        # Preserve the actual conditional empty-object request: an empty
        # local range alone is not evidence of the observed current object.
        if before_window is not None:
            before_window()
        with files.open_range(version) as chunks:
            for chunk in chunks:
                raise RuntimeError("Empty FILE returned unexpected content")
        return 0
    while not checkpoint.complete:
        if before_window is not None:
            before_window()
        start, stop = checkpoint.next_window(window_bytes)
        position = start
        with files.open_checkpoint(checkpoint, max_bytes=window_bytes) as chunks:
            for chunk in chunks:
                consume(chunk)
                position += len(chunk)
        if position != stop:
            raise RuntimeError("Consumed byte count differs from exact FILE window")
        checkpoint = checkpoint.advance(start, stop)
        if commit is not None:
            commit(checkpoint)
    return checkpoint.next_offset


@dataclass(frozen=True, slots=True)
class VerifiedStageArtifact:
    space: FileSpace
    source: StageSource
    content_sha256: str
    mime_type: str

    def __post_init__(self):
        if (not isinstance(self.space, FileSpace) or self.space.kind != "stages"
                or not isinstance(self.source, StageSource) or self.source.immutable_version_id is None
                or not _sha(self.content_sha256) or type(self.mime_type) is not str or not 1 <= len(self.mime_type) <= 256
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in self.mime_type)):
            raise ValueError("Exact application-verified immutable Stage artifact required")


def verify_acknowledged_stage_artifact(files: FileClient, uploaded: FileVersion, expected_sha256: str,
                                       mime_type: str, *, max_bytes: int, timeout: float,
                                       window_bytes: int = 64 * 1024 * 1024) -> VerifiedStageArtifact:
    """Reopen known-success upload under original HEAD/read authority and verify all bytes.

    The caller must already have saved a positive original FILE write ACK, not
    reconstructed it using HEAD after an uncertain write. The returned artifact
    is application evidence, neither a signed authorship receipt nor a read grant.
    The deadline bounds starting fresh windows, not already blocked transport I/O.
    """
    if (not isinstance(files, FileClient) or not isinstance(uploaded, FileVersion)
            or uploaded.location.kind != "stages" or not _sha(expected_sha256)
            or type(max_bytes) is not int or not 0 <= uploaded.size <= max_bytes
            or type(timeout) not in (int, float) or not isfinite(timeout) or timeout <= 0
            or type(window_bytes) is not int or not 1 <= window_bytes <= 64 * 1024 * 1024):
        raise ValueError("Exact known-success Stage FILE and bounded read budget required")
    deadline = monotonic() + timeout
    entry = files.metadata(uploaded.location)
    version = entry.require_version()
    source = StageSource.from_entry(entry)
    if (version.version != uploaded.version or version.size != uploaded.size
            or version.content_type != mime_type or monotonic() >= deadline):
        raise DatasetReadError("Original Stage FILE metadata differs from acknowledged output")
    digest = sha256()

    def check_deadline():
        if monotonic() >= deadline:
            raise TimeoutError("Stage output verification deadline exceeded")
    def observe(chunk):
        check_deadline()
        digest.update(chunk)

    if (consume_file(files, version, observe, before_window=check_deadline, window_bytes=window_bytes) != version.size
            or digest.hexdigest() != expected_sha256 or monotonic() >= deadline):
        raise DatasetReadError("Original Stage FILE bytes differ from expected output")
    location = uploaded.location
    return VerifiedStageArtifact(FileSpace(location.kind, location.catalog, location.schema, location.space),
                                 source, expected_sha256, mime_type)


_MAX_DRIVER_PUT_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class FileOutputIntent:
    """One bounded application-owned octet-stream artifact, not a provider grant.

    The caller owns the dedicated Stage output namespace. The basename is
    bound to its exact application progress and payload digest, never a
    mutable alias. This does not make the original PUT a conditional create.
    """
    candidate: ApplicationCheckpoint
    transform_sha256: str
    stage_id: str
    destination_table_id: str
    location: FileLocation
    size: int
    content_sha256: str

    def __post_init__(self):
        if (not isinstance(self.candidate, ApplicationCheckpoint) or not _sha(self.candidate.output_key)
                or not _sha(self.transform_sha256) or not _sha(self.content_sha256)
                or type(self.size) is not int or not 0 < self.size <= _MAX_DRIVER_PUT_BYTES
                or not isinstance(self.location, FileLocation) or self.location.kind != "stages"
                or "/" not in self.location.path
                or self.location.path.rsplit("/", 1)[1] != self.candidate.output_key + "-" + self.content_sha256 + ".bin"):
            raise ValueError("Exact bounded single FILE output intent and application-owned content path required")
        for value in (self.stage_id, self.destination_table_id):
            if type(value) is not str or str(UUID(value)) != value:
                raise ValueError("Original canonical Stage and destination identifiers required")

    @classmethod
    def for_payload(cls, candidate, transform_sha256, stage_id, destination_table_id, space, prefix, payload):
        if (not isinstance(space, FileSpace) or isinstance(space, FileLocation) or space.kind != "stages"
                or type(prefix) is not str or not prefix or type(payload) is not bytes
                or not 0 < len(payload) <= _MAX_DRIVER_PUT_BYTES
                or not isinstance(candidate, ApplicationCheckpoint) or not _sha(candidate.output_key)):
            raise ValueError("Choose a dedicated original Stage namespace and bounded immutable output bytes")
        digest = sha256(payload).hexdigest()
        location = FileLocation(space.kind, space.catalog, space.schema, space.space,
                                prefix + "/" + candidate.output_key + "-" + digest + ".bin")
        return cls(candidate, transform_sha256, stage_id, destination_table_id, location, len(payload), digest)

    def require_payload(self, payload):
        if type(payload) is not bytes or len(payload) != self.size or sha256(payload).hexdigest() != self.content_sha256:
            raise ValueError("Actual FILE output bytes differ from the frozen application attempt")

    def wire(self):
        location = self.location
        return {"version": 1, "candidate": self.candidate.wire(), "transform_sha256": self.transform_sha256,
                "stage_id": self.stage_id, "destination_table_id": self.destination_table_id,
                "location": {"kind": location.kind, "catalog": location.catalog, "schema": location.schema,
                             "space": location.space, "path": location.path},
                "size": self.size, "content_sha256": self.content_sha256}

    @classmethod
    def from_wire(cls, value):
        if (type(value) is not dict or set(value) != {"version", "candidate", "transform_sha256", "stage_id",
                                                     "destination_table_id", "location", "size", "content_sha256"}
                or type(value["version"]) is not int or value["version"] != 1
                or type(value["location"]) is not dict
                or set(value["location"]) != {"kind", "catalog", "schema", "space", "path"}):
            raise ValueError("Invalid original FILE output intent")
        restored = cls(ApplicationCheckpoint.from_wire(value["candidate"]), value["transform_sha256"],
                       value["stage_id"], value["destination_table_id"], FileLocation(**value["location"]),
                       value["size"], value["content_sha256"])
        if restored.wire() != value:
            raise ValueError("FILE output intent differs from exact saved evidence")
        return restored


@dataclass(frozen=True, slots=True)
class FileOutputAttempt:
    """The original one-row attempt: unknown PUT or a saved actual positive ACK."""
    intent: FileOutputIntent
    acknowledged: FileVersion | None = None

    def __post_init__(self):
        if not isinstance(self.intent, FileOutputIntent):
            raise ValueError("Exact original FILE output attempt required")
        ack = self.acknowledged
        if ack is not None and (not isinstance(ack, FileVersion) or ack.location != self.intent.location
                                or ack.size != self.intent.size
                                or ack.content_type not in (None, "application/octet-stream")):
            raise ValueError("Original FILE receipt differs from the frozen output attempt")

    def wire(self):
        return {"version": 2, "kind": "single_put_stage_output", "intent": self.intent.wire(),
                "acknowledged": self.acknowledged.to_dict() if self.acknowledged is not None else None}

    @classmethod
    def from_wire(cls, value):
        if (type(value) is not dict or set(value) != {"version", "kind", "intent", "acknowledged"}
                or type(value["version"]) is not int or value["version"] != 2
                or value["kind"] != "single_put_stage_output"):
            raise ValueError("Invalid saved single-PUT attempt")
        restored = cls(FileOutputIntent.from_wire(value["intent"]),
                       FileVersion.from_dict(value["acknowledged"]) if value["acknowledged"] is not None else None)
        if restored.wire() != value:
            raise ValueError("Saved FILE attempt is not exact canonical evidence")
        return restored


@dataclass(frozen=True, slots=True)
class FileOutputRosterIntent:
    """A single application progress with a bounded, exact multi-FILE roster."""
    outputs: tuple[FileOutputIntent, ...]

    def __post_init__(self):
        if (type(self.outputs) is not tuple or not 2 <= len(self.outputs) <= 64
                or any(not isinstance(item, FileOutputIntent) for item in self.outputs)):
            raise ValueError("A bounded roster of two to 64 exact FILE intents is required")
        ordered = tuple(sorted(self.outputs, key=lambda item: item.location.path.encode("utf-16-be")))
        first = ordered[0]
        space = FileSpace(first.location.kind, first.location.catalog, first.location.schema, first.location.space)
        if (len({item.location.path for item in ordered}) != len(ordered)
                or sum(item.size for item in ordered) > _MAX_DRIVER_PUT_BYTES
                or any((item.candidate, item.transform_sha256, item.stage_id, item.destination_table_id,
                        FileSpace(item.location.kind, item.location.catalog, item.location.schema, item.location.space))
                       != (first.candidate, first.transform_sha256, first.stage_id, first.destination_table_id, space)
                       for item in ordered)):
            raise ValueError("One exact application, Stage, destination and unique bounded FILE roster required")
        object.__setattr__(self, "outputs", ordered)

    @property
    def candidate(self):
        return self.outputs[0].candidate

    def wire(self):
        return {"outputs": [item.wire() for item in self.outputs]}

    @classmethod
    def from_wire(cls, value):
        if (type(value) is not dict or set(value) != {"outputs"} or type(value["outputs"]) is not list
                or not 2 <= len(value["outputs"]) <= 64):
            raise ValueError("Invalid saved FILE output roster")
        restored = cls(tuple(FileOutputIntent.from_wire(item) for item in value["outputs"]))
        if restored.wire() != value:
            raise ValueError("FILE roster differs from exact canonical saved evidence")
        return restored


@dataclass(frozen=True, slots=True)
class FileOutputRosterAttempt:
    """The acknowledged exact prefix; entered without ACK is permanently UNKNOWN."""
    intent: FileOutputRosterIntent
    acknowledged: tuple[FileVersion, ...] = ()
    entered: bool = False

    def __post_init__(self):
        if (not isinstance(self.intent, FileOutputRosterIntent) or type(self.acknowledged) is not tuple
                or type(self.entered) is not bool or len(self.acknowledged) > len(self.intent.outputs)
                or (self.entered and self.complete)):
            raise ValueError("Invalid bounded exact FILE attempt prefix")
        for original, ack in zip(self.intent.outputs, self.acknowledged):
            if not isinstance(ack, FileVersion):
                raise ValueError("A saved prefix requires actual positive FILE acknowledgements")
            FileOutputAttempt(original, ack)

    @property
    def complete(self):
        return len(self.acknowledged) == len(self.intent.outputs)

    def wire(self):
        return {"version": 3, "kind": "bounded_file_roster_stage_output", "intent": self.intent.wire(),
                "acknowledged": [item.to_dict() for item in self.acknowledged], "entered": self.entered}

    @classmethod
    def from_wire(cls, value):
        if (type(value) is not dict or set(value) != {"version", "kind", "intent", "acknowledged", "entered"}
                or type(value["version"]) is not int or value["version"] != 3
                or value["kind"] != "bounded_file_roster_stage_output"
                or type(value["acknowledged"]) is not list or len(value["acknowledged"]) > 64
                or type(value["entered"]) is not bool):
            raise ValueError("Invalid saved FILE output roster attempt")
        restored = cls(FileOutputRosterIntent.from_wire(value["intent"]),
                       tuple(FileVersion.from_dict(item) for item in value["acknowledged"]), value["entered"])
        if restored.wire() != value:
            raise ValueError("Saved FILE roster attempt is not exact canonical evidence")
        return restored


@dataclass(frozen=True, slots=True)
class MultipartFileOutputAttempt:
    """The original app's bounded multipart session and durable completion ACK.

    No session receipt means begin was entered but its outcome is unknown.
    Attempted part/completion without a positive receipt never authorizes
    another external request. The upload token is sensitive application state.
    """
    intent: FileOutputIntent
    receipt: MultipartReceipt | None = None
    acknowledged: FileVersion | None = None

    def __post_init__(self):
        if not isinstance(self.intent, FileOutputIntent):
            raise ValueError("Exact original bounded multipart FILE intent required")
        receipt, ack = self.receipt, self.acknowledged
        if receipt is not None and (not isinstance(receipt, MultipartReceipt)
                or receipt.location != self.intent.location or receipt.total_bytes != self.intent.size
                or receipt.content_type != "application/octet-stream"
                or (receipt.source_manifest is not None
                    and receipt.source_manifest.sha256 != self.intent.content_sha256)):
            raise ValueError("Multipart session differs from the frozen original FILE intent")
        if ack is not None and (receipt is None or not receipt.completion_attempted
                or not isinstance(ack, FileVersion) or ack.location != self.intent.location
                or ack.size != self.intent.size or ack.content_type not in (None, "application/octet-stream")):
            raise ValueError("Multipart completion ACK differs from the frozen original FILE attempt")

    @property
    def uncertain(self):
        return self.receipt is None or (
            self.acknowledged is None and
            (self.receipt.part_attempted is not None or self.receipt.completion_attempted))

    def wire(self):
        return {"version": 4, "kind": "multipart_stage_output", "intent": self.intent.wire(),
                "receipt": self.receipt.to_dict() if self.receipt is not None else None,
                "acknowledged": self.acknowledged.to_dict() if self.acknowledged is not None else None}

    @classmethod
    def from_wire(cls, value):
        if (type(value) is not dict or set(value) != {"version", "kind", "intent", "receipt", "acknowledged"}
                or type(value["version"]) is not int or value["version"] != 4
                or value["kind"] != "multipart_stage_output"):
            raise ValueError("Invalid saved multipart FILE attempt")
        restored = cls(FileOutputIntent.from_wire(value["intent"]),
                       MultipartReceipt.from_dict(value["receipt"]) if value["receipt"] is not None else None,
                       FileVersion.from_dict(value["acknowledged"]) if value["acknowledged"] is not None else None)
        if restored.wire() != value:
            raise ValueError("Saved multipart FILE attempt is not exact canonical evidence")
        return restored


class FileOutputOutcomeUncertain(DatasetReadError):
    """No positive FILE ACK was durably saved. Never repeat the original write automatically."""

    def __init__(self, attempt: FileOutputAttempt | FileOutputRosterAttempt | MultipartFileOutputAttempt):
        operation = "multipart" if isinstance(attempt, MultipartFileOutputAttempt) else "PUT"
        super().__init__(f"Original FILE {operation} outcome is UNKNOWN; no automatic retry, path reuse or clearing")
        self.attempt = attempt


@dataclass(frozen=True, slots=True)
class StageOutputIntent:
    """A saved application attempt, not authoritative derived Dataset lineage."""
    candidate: ApplicationCheckpoint
    transform_sha256: str
    stage_id: str
    destination_table_id: str
    artifacts: tuple[VerifiedStageArtifact, ...]
    request: StageImportRequest = field(init=False)

    def __post_init__(self):
        if (not isinstance(self.candidate, ApplicationCheckpoint) or not _sha(self.candidate.output_key)
                or not _sha(self.transform_sha256) or type(self.artifacts) is not tuple
                or not 1 <= len(self.artifacts) <= 4096
                or any(not isinstance(artifact, VerifiedStageArtifact) for artifact in self.artifacts)
                or len({artifact.space for artifact in self.artifacts}) != 1):
            raise ValueError("One exact application candidate, transform and verified Stage artifact roster required")
        ordered = tuple(sorted(self.artifacts, key=lambda item: item.source.relative_path.encode("utf-16-be")))
        object.__setattr__(self, "artifacts", ordered)
        # The intent stays stable across artifact changes or ownership handoff.
        # The original Stage request hash *does* bind the artifact roster.
        # Changed bytes/versions under the same intent must never become a second publication.
        space = ordered[0].space
        key = _identity("pangrova.stage-output-intent.v1", self.candidate.selection_digest,
                        self.candidate.shard_id, self.candidate.epoch, self.candidate.output_key,
                        self.transform_sha256, self.stage_id, self.destination_table_id,
                        [space.kind, space.catalog, space.schema, space.space])
        import_id = str(uuid5(NAMESPACE_URL, key))
        object.__setattr__(self, "request", StageImportRequest.expected_exact(
            import_id, self.stage_id, self.destination_table_id, tuple(item.source for item in ordered)))

    def wire(self):
        """Exact attempt evidence for application-owned durable storage; no credentials."""
        space = self.artifacts[0].space
        return {"version": 1, "candidate": self.candidate.wire(), "transform_sha256": self.transform_sha256,
                "stage_id": self.stage_id, "destination_table_id": self.destination_table_id,
                "space": {"kind": space.kind, "catalog": space.catalog, "schema": space.schema, "space": space.space},
                "artifacts": [{"source": item.source.to_wire(), "content_sha256": item.content_sha256,
                               "mime_type": item.mime_type} for item in self.artifacts],
                "request": self.request.to_wire()}

    @classmethod
    def from_wire(cls, value):
        if (type(value) is not dict or set(value) != {"version", "candidate", "transform_sha256", "stage_id",
                                                    "destination_table_id", "space", "artifacts", "request"}
                or type(value["version"]) is not int or value["version"] != 1
                or type(value["artifacts"]) is not list or not 1 <= len(value["artifacts"]) <= 4096
                or type(value["space"]) is not dict
                or set(value["space"]) != {"kind", "catalog", "schema", "space"}):
            raise ValueError("Invalid Stage output intent")
        space = FileSpace(**value["space"])
        artifacts = []
        for item in value["artifacts"]:
            if (type(item) is not dict or set(item) != {"source", "content_sha256", "mime_type"}
                    or type(item["source"]) is not dict
                    or set(item["source"]) != {"relativePath", "immutableVersionId", "sizeBytes"}):
                raise ValueError("Invalid Stage output artifact")
            source = item["source"]
            artifacts.append(VerifiedStageArtifact(space, StageSource(source["relativePath"],
                source["immutableVersionId"], source["sizeBytes"]), item["content_sha256"], item["mime_type"]))
        restored = cls(ApplicationCheckpoint.from_wire(value["candidate"]), value["transform_sha256"],
                       value["stage_id"], value["destination_table_id"], tuple(artifacts))
        if restored.wire() != value:
            raise ValueError("Stage output intent differs from exact saved request and artifact roster")
        return restored


def submit_or_observe_stage_output(stage: StageClient, intent: StageOutputIntent, mark_first_attempt):
    """Issue one original submission, or recover using only authorized GET.

    mark_first_attempt(intent.wire()) must durably and atomically store this
    exact intent before returning True on the first attempt, False only for
    the same saved attempt, and reject conflicting evidence. It must be
    caller-owned; the SDK does not invent a distributed submission ledger.
    A lost response propagates, and any subsequent exact attempt uses GET.
    """
    if not isinstance(stage, StageClient) or not isinstance(intent, StageOutputIntent) or not callable(mark_first_attempt):
        raise ValueError("Original Stage client, exact intent and durable caller attempt marker are required")
    first = mark_first_attempt(intent.wire())
    if type(first) is not bool:
        raise ValueError("Caller attempt marker must return an explicit first-attempt decision")
    if first:
        stage.submit_import(intent.request)
    return stage.status_for(intent.request)


def require_published_stage_output(stage: StageClient, intent: StageOutputIntent):
    """Verify original terminal publication and actual per-source content receipts.

    This proves the ordinary Stage request and content, not a derived Dataset
    lineage, independent model proof, or application cursor confirmation.
    """
    if not isinstance(stage, StageClient) or not isinstance(intent, StageOutputIntent):
        raise ValueError("Original Stage client and exact intent are required")
    status = stage.status_for(intent.request)
    if status.state != "PUBLISHED":
        raise DatasetReadError("Original Stage output is not published")
    with closing(stage.iter_sources(intent.request.import_id, expected_status=status)) as observed:
        for artifact in intent.artifacts:
            row = next(observed, None)
            if (row is None or row.phase != "PUBLISHED" or row.relative_path != artifact.source.relative_path
                    or row.size_bytes != artifact.source.size_bytes or row.content_sha256 != artifact.content_sha256
                    or row.mime_type != artifact.mime_type):
                raise DatasetReadError("Original Stage publication content differs from verified artifact")
        if next(observed, None) is not None:
            raise DatasetReadError("Original Stage publication contains unverified sources")
    if stage.status_for(intent.request) != status:
        raise DatasetReadError("Original Stage publication changed during receipt reconciliation")
    return status
