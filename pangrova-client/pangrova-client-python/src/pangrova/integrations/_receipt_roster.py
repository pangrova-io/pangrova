"""Bounded, credential-free framework validation of already verified Stage receipts.

The roster does not prove FILE authorship or submit data itself. It carries
only metadata identities from the application's preverified ordinary Stage
intent. All original authorization, publication and checkpoint commits
remain with their existing driver/application owners.
"""
from dataclasses import dataclass
import struct

from ._input import _identity
from ._output import StageOutputIntent
from ._checkpoint import _sha

RECEIPT_COLUMNS = ("artifact_ordinal", *(f"receipt_sha256_{n}" for n in range(4)))
SUMMARY_COLUMNS = ("verified_count", *(f"roster_sha256_{n}" for n in range(4)))


def _words(digest):
    return struct.unpack(">4q", bytes.fromhex(digest))


def _i64(value):
    return type(value) is int and -(1 << 63) <= value < (1 << 63)


@dataclass(frozen=True, slots=True)
class StageReceiptRoster:
    """Exact digest roster, at most 4,096 descriptors; no paths or credentials."""
    expected: tuple[str, ...]

    def __post_init__(self):
        if (type(self.expected) is not tuple or not 1 <= len(self.expected) <= 4096
                or any(not _sha(value) for value in self.expected)
                or len(set(self.expected)) != len(self.expected)):
            raise ValueError("Expected bounded unique Stage receipt roster")

    @classmethod
    def from_intent(cls, intent):
        if not isinstance(intent, StageOutputIntent):
            raise TypeError("Exact known-positive Stage output intent required")
        # Canonical request covers the entire roster: compute once, not O(n²).
        request_sha256 = intent.request.request_sha256()
        return cls(tuple(_identity("pangrova.stage-receipt-roster.v1", request_sha256,
                                   intent.candidate.output_key, intent.transform_sha256, ordinal,
                                   artifact.source.relative_path, artifact.source.immutable_version_id,
                                   artifact.source.size_bytes, artifact.content_sha256, artifact.mime_type)
                         for ordinal, artifact in enumerate(intent.artifacts)))

    @property
    def full_mask(self):
        return (1 << len(self.expected)) - 1

    @property
    def commitment(self):
        return _identity("pangrova.stage-receipt-roster-commitment.v1", self.expected)

    def rows(self):
        return tuple(dict(zip(RECEIPT_COLUMNS, (ordinal, *_words(digest))))
                     for ordinal, digest in enumerate(self.expected))

    def summary(self):
        return dict(zip(SUMMARY_COLUMNS, (len(self.expected), *_words(self.commitment))))

    def mask_rows(self, rows):
        mask = 0
        for row in rows:
            if (type(row) is not dict or set(row) != set(RECEIPT_COLUMNS)
                    or any(not _i64(row[name]) for name in RECEIPT_COLUMNS)):
                raise ValueError("Stage receipt rows must contain exactly five signed 64-bit integers")
            ordinal = row[RECEIPT_COLUMNS[0]]
            if not 0 <= ordinal < len(self.expected):
                raise ValueError("Stage artifact ordinal outside original roster")
            bit = 1 << ordinal
            actual = struct.pack(">4q", *(row[name] for name in RECEIPT_COLUMNS[1:])).hex()
            if mask & bit or actual != self.expected[ordinal]:
                raise ValueError("Repeated ordinal or changed original Stage receipt digest")
            mask |= bit
        return mask

    def mask_arrow(self, block):
        """Charge the tiny descriptor bound before converting any Arrow rows."""
        import pyarrow as pa
        if not isinstance(block, (pa.Table, pa.RecordBatch)):
            raise ValueError("Exact Arrow receipt descriptor batch required")
        self.require_arrow_schema(block.schema)
        if block.num_rows > len(self.expected):
            raise ValueError("Stage receipt block exceeds original roster")
        return self.mask_rows(block.to_pylist())

    @staticmethod
    def require_arrow_schema(schema):
        import pyarrow as pa
        if (not isinstance(schema, pa.Schema) or tuple(schema.names) != RECEIPT_COLUMNS
                or schema.metadata or any(field.type != pa.int64() or field.metadata for field in schema)):
            raise ValueError("Exact signed INT64 Stage receipt descriptor schema required")

    def encode_mask(self, mask):
        if type(mask) is not int or mask < 0 or mask & ~self.full_mask:
            raise ValueError("Invalid Stage receipt coverage mask")
        return mask.to_bytes((len(self.expected) + 7) // 8, "big").hex()

    def decode_mask(self, value):
        width = 2 * ((len(self.expected) + 7) // 8)
        if not isinstance(value, str) or len(value) != width or any(ch not in "0123456789abcdef" for ch in value):
            raise ValueError("Noncanonical Stage receipt coverage mask")
        mask = int(value, 16)
        if mask & ~self.full_mask:
            raise ValueError("Coverage mask extends past original Stage receipt roster")
        return mask

    @staticmethod
    def add_mask(prior, part):
        if prior & part:
            raise ValueError("Repeated Stage receipt ordinal across framework tasks")
        return prior | part

    def require_complete(self, fragments):
        mask = 0
        for index, fragment in enumerate(fragments):
            if index >= 4096:
                raise ValueError("Stage receipt task results exceed original bounded application domain")
            mask = self.add_mask(mask, self.decode_mask(fragment))
        if mask != self.full_mask:
            raise ValueError("Incomplete original Stage receipt roster")

    def arrow_table(self):
        """Optional bounded Arrow descriptors; core imports no Arrow until called."""
        import pyarrow as pa
        schema = pa.schema([(name, pa.int64()) for name in RECEIPT_COLUMNS])
        return pa.Table.from_pylist(self.rows(), schema=schema)
