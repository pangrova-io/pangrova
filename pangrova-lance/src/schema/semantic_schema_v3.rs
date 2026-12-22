//! Explicit V3 identity for a validated official Lance15 Arrow schema.
//!
//! V1 is the persisted metadata-free physical fingerprint; V2 is the
//! independently qualified Arrow58 semantic identity. Neither can be
//! substituted for this distinct V3 identity. The V3 codec uses the official
//! Arrow IPC 59.3.3 writer from the released Lance15 lock. It preserves table,
//! field, nested field, and extension metadata. The writer sorts metadata keys and assigns
//! dictionary IDs in schema traversal order. Exact Lance field IDs, file
//! carriers, and object revisions remain governed by the manifest identity and
//! accepted inventory, not by this Arrow schema identity.
//!
//! This module is linked only by the independent official Lance15 cohort.
//! Production catalog, ABI, and persisted transaction contracts remain gated.
use arrow_schema::Schema;

use crate::schema::semantic_schema_digest::digest;

// The bytes and encoding are versioned together. Never change them in place.
const DOMAIN: &[u8] = b"pangrova.lance.semantic-schema.v3\0";

/// A V3 digest is deliberately not interchangeable with V1 or V2.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SemanticSchemaIdentityV3([u8; 32]);

impl SemanticSchemaIdentityV3 {
    /// Compute the identity of an already validated, bounded Arrow schema.
    /// This is an identity codec, not a format-admission or ownership check.
    pub(crate) fn from_arrow(schema: &Schema) -> Self {
        Self(digest(schema, DOMAIN))
    }

    /// Decode bytes only after the enclosing authority explicitly declares V3.
    pub(crate) fn from_digest(digest: [u8; 32]) -> Self {
        Self(digest)
    }

    pub(crate) fn digest(self) -> [u8; 32] {
        self.0
    }

    pub(crate) fn matches(self, schema: &Schema) -> bool {
        self == Self::from_arrow(schema)
    }
}
