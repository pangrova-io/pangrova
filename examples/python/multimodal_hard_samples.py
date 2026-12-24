"""Record and rank exact external evaluation feedback in an authorized lakehouse table."""

from dataclasses import dataclass
from hashlib import sha256
import json
import re
from uuid import UUID

from pangrova import Client
from pangrova.dataset_external_media import ExternalMediaManifest, discover_external_media

_DIGEST = re.compile(r"[a-f0-9]{64}")
_TABLE = re.compile(r"[a-z][a-z0-9_]{0,62}(?:\.[a-z][a-z0-9_]{0,62}){2}")
_COLUMNS = ("manifest_sha256", "media_root_sha256", "member_id", "object_sha256", "evaluator_sha256",
            "policy_sha256", "evaluation_id", "score_ppm", "review_requested", "feedback_sha256")


def _table(name: str) -> str:
    if type(name) is not str or _TABLE.fullmatch(name) is None:
        raise ValueError("Choose an authorized catalog.schema.feedback_table")
    return ".".join(f'"{item}"' for item in name.split("."))


def _sha(value: str) -> str:
    if type(value) is not str or _DIGEST.fullmatch(value) is None:
        raise ValueError("Expected an exact lowercase SHA-256 digest")
    return value


@dataclass(frozen=True, slots=True)
class ExternalFeedback:
    evaluation_id: UUID
    member_id: str
    evaluator_sha256: str
    policy_sha256: str
    score_ppm: int
    review_requested: bool

    def __post_init__(self):
        if (not isinstance(self.evaluation_id, UUID) or type(self.member_id) is not str or not self.member_id
                or type(self.score_ppm) is not int or not 0 <= self.score_ppm <= 1_000_000
                or type(self.review_requested) is not bool):
            raise ValueError("Invalid external evaluation feedback")
        _sha(self.evaluator_sha256)
        _sha(self.policy_sha256)


def record_feedback(client: Client, manifest: ExternalMediaManifest, table: str, feedback: ExternalFeedback) -> int | None:
    """Use the ordinary SQL write/journal with one stable key for the exact external evaluation event."""
    target = _table(table)
    if not isinstance(manifest, ExternalMediaManifest) or not isinstance(feedback, ExternalFeedback):
        raise ValueError("Exact original media manifest and external feedback required")
    current = discover_external_media(client, manifest.dataset)
    if current != manifest:
        raise ValueError("Original authorized media release changed before feedback")
    members = {member.member_id: member for member in current.members}
    if feedback.member_id not in members:
        raise ValueError("Feedback cannot target a sample outside the original retained release")
    member = members[feedback.member_id]
    identity = (
        current.dataset.manifest_sha256, current.media_root_sha256, member.member_id, member.object_sha256,
        feedback.evaluator_sha256, feedback.policy_sha256, str(feedback.evaluation_id),
    )
    values = (*identity, feedback.score_ppm, feedback.review_requested)
    stable_key = sha256(json.dumps([table, *identity], separators=(",", ":")).encode("utf-8")).hexdigest()
    payload = sha256(json.dumps(values, separators=(",", ":")).encode("utf-8")).hexdigest()
    sql = f"INSERT INTO {target} ({', '.join(_COLUMNS)}) VALUES ({', '.join('?' for _ in _COLUMNS)})"
    return client.execute_update(sql, (*values, payload), idempotency_key=f"media-feedback-{stable_key}")


def select_hard_samples(client: Client, manifest: ExternalMediaManifest, table: str, *,
                           evaluator_sha256: str, policy_sha256: str, minimum_ppm: int = 0,
                           limit: int = 128):
    """Read a bounded, verified review cohort over the ordinary SQL/Flight entry point."""
    if (not isinstance(manifest, ExternalMediaManifest)
            or type(minimum_ppm) is not int or not 0 <= minimum_ppm <= 1_000_000
            or type(limit) is not int or not 1 <= limit <= 128):
        raise ValueError("Bound the scores and review cohort")
    target = _table(table)
    _sha(evaluator_sha256)
    _sha(policy_sha256)
    current = discover_external_media(client, manifest.dataset)
    if current != manifest:
        raise ValueError("Original authorized media release changed before selecting hard samples")
    sql = f"""
        WITH observations AS (
            SELECT member_id, object_sha256, evaluation_id, MAX(score_ppm) AS score_ppm
            FROM {target}
            WHERE manifest_sha256 = ? AND media_root_sha256 = ?
                AND evaluator_sha256 = ? AND policy_sha256 = ?
            GROUP BY member_id, object_sha256, evaluation_id
            HAVING COUNT(DISTINCT feedback_sha256) = 1 AND COUNT(DISTINCT score_ppm) = 1
                AND MIN(CASE WHEN review_requested THEN 1 ELSE 0 END) = 1
        )
        SELECT member_id, object_sha256, MAX(score_ppm) AS score_ppm
        FROM observations
        WHERE score_ppm >= ?
        GROUP BY member_id, object_sha256
        ORDER BY score_ppm DESC, member_id ASC, object_sha256 ASC
        LIMIT {limit}
        """
    parameters = (current.dataset.manifest_sha256, current.media_root_sha256,
                  evaluator_sha256, policy_sha256, minimum_ppm)
    members = {member.member_id: member.object_sha256 for member in current.members}
    result = []
    seen = set()
    with client.submit(sql, parameters) as query, query.batches() as batches:
        for batch in batches:
            for row in batch.to_pylist():
                if (len(result) == limit or set(row) != {"member_id", "object_sha256", "score_ppm"}
                        or type(row["member_id"]) is not str or row["member_id"] in seen
                        or row["member_id"] not in members or members[row["member_id"]] != row["object_sha256"]
                        or type(row["score_ppm"]) is not int or not minimum_ppm <= row["score_ppm"] <= 1_000_000):
                    raise ValueError("Ranked feedback differs from the exact authorized release or budget")
                seen.add(row["member_id"])
                result.append((row["member_id"], row["score_ppm"]))
    if discover_external_media(client, current.dataset) != current:
        raise ValueError("Original authorized media release changed before review cohort delivery")
    return tuple(result)
