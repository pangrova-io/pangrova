package org.pangrova.streaming.api.cdc;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.enums.CdcSourceScalarType;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Typed facts declared in the actual source-record wire representation.
 * This is an observation, not an attestation of producer routing, target key ownership,
 * cross-transaction order, or publication eligibility. Unknown declarations remain absent.
 */
@Experimental
public record CdcDeclaredSourceEvidence(Optional<TransportKey> transportKey,
        Optional<TransactionPosition> transaction) {

    private static final CdcDeclaredSourceEvidence EMPTY =
            new CdcDeclaredSourceEvidence(Optional.empty(), Optional.empty());

    public CdcDeclaredSourceEvidence {
        Objects.requireNonNull(transportKey, "transportKey");
        Objects.requireNonNull(transaction, "transaction");
    }

    public static CdcDeclaredSourceEvidence empty() {
        return EMPTY;
    }

    /**
     * The observed named fields and wire types in a schema-bearing transport key.
     * The declaration digest describes the provider's observed schema representation;
     * the encoded digest describes the actual original serialized key bytes.
     * Neither implies equality with a target key or a producer partition function.
     */
    public record TransportKey(Optional<String> schemaName, String declarationSha256,
            String encodedKeySha256, List<KeyField> fields) {
        public TransportKey {
            Objects.requireNonNull(schemaName, "schemaName");
            if (schemaName.filter(String::isBlank).isPresent()) {
                throw new IllegalArgumentException("Blank source key schema name");
            }
            Sha256Digests.requireSha256(declarationSha256, "source key declaration");
            Sha256Digests.requireSha256(encodedKeySha256, "encoded source key");
            fields = List.copyOf(fields);
            var names = new HashSet<String>();
            if (fields.isEmpty() || fields.stream().anyMatch(field -> !names.add(field.name()))) {
                throw new IllegalArgumentException("Source transport key requires distinct named fields");
            }
        }
    }

    /** A conservatively supported non-null scalar key field with its actual declared width. */
    public record KeyField(String name, CdcSourceScalarType type, boolean nullable, Object value) {
        public KeyField {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Source key field requires a name");
            }
            Objects.requireNonNull(type, "source key type");
            if (!type.accepts(value)) {
                throw new IllegalArgumentException("Source key field differs from its declared scalar type");
            }
        }
    }

    /** Positions within one explicitly declared source transaction, never across transactions. */
    public record TransactionPosition(String transactionId, long totalOrder, long dataCollectionOrder) {
        public TransactionPosition {
            if (transactionId == null || transactionId.isBlank() || totalOrder <= 0
                    || dataCollectionOrder <= 0 || dataCollectionOrder > totalOrder) {
                throw new IllegalArgumentException("Invalid declared source transaction position");
            }
        }
    }
}
