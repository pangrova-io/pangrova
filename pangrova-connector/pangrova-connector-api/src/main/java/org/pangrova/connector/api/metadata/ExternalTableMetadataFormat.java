package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Connector-owned SDK decoder for a fixed external metadata version.
 * This is OBSERVED metadata only: it does not attest physical table membership, grant table reads,
 * or authorize adoption, maintenance, retention or deletion.
 */
@Experimental
public interface ExternalTableMetadataFormat {
    /** Storage revision scope used by external metadata observation and exact readback. */
    String OBSERVATION_PROFILE = "external-table-metadata-observation-v1";
    long MAX_OBSERVATION_BYTES = 64L * 1024 * 1024;

    Observation observe(Selection selection, MetadataReader reader) throws IOException;

    /**
     * Verify an independently read back, immutable roster under the original host route.
     * Only metadata bodies may be fetched via the separately budgeted, exact host reader.
     */
    default void verifyReadClosure(Selection selection, Observation metadata, long sequence,
            Map<String, MetadataReceipt> verifiedRoster, MetadataReader reader) throws IOException {
        throw new UnsupportedOperationException("External format has no verified read closure");
    }

    /**
     * Bind just the authenticated original Iceberg table declaration before column and row policies.
     * The reader may supply only the accepted primary metadata object, never a data or manifest range.
     */
    default org.pangrova.connector.api.metadata.table.ConnectorReadSelection bindFrozenIcebergDeclaration(
            ExternalIcebergReadSnapshot original, MetadataReader reader,
            java.util.function.Consumer<Optional<org.pangrova.connector.api.metadata.table.TableIdentity>> check)
            throws IOException {
        throw new UnsupportedOperationException("External format has no frozen Iceberg declaration capability");
    }

    /**
     * Plan the fixed external Iceberg snapshot using only the host's exact range lease.
     * A plan contains no live provider access and is not a Worker grant.
     */
    default FrozenRead planFrozenIcebergRead(ExternalIcebergReadSnapshot original, SourceCatalogDeclaration catalog,
            org.pangrova.connector.api.metadata.table.ConnectorTableHandle selector, String externalRoot,
            SplitPlanningBudget budget, int maximumFooterBytes, FrozenRangeReader reader,
            java.util.function.Consumer<Optional<org.pangrova.connector.api.metadata.table.TableIdentity>> check)
            throws IOException {
        throw new UnsupportedOperationException("External format has no frozen Iceberg planning capability");
    }

    /** Reads only the two original metadata objects before SQL policy binding. */
    default org.pangrova.connector.api.metadata.table.ConnectorReadSelection bindExternalPaimon(
            ExternalPaimonReadSnapshot original, MetadataReader reader) throws IOException {
        throw new UnsupportedOperationException("No external Paimon read declaration");
    }

    /** Inspect the exact signed manifest closure after SQL policies, without opening row data. */
    default FrozenRead planExternalPaimon(ExternalPaimonReadSnapshot original, SourceCatalogDeclaration catalog,
            MetadataReader reader, SplitPlanningBudget budget) throws IOException {
        throw new UnsupportedOperationException("No external Paimon split planner");
    }

    /** Detached exact read selection and its original marked splits. */
    record FrozenRead(org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection,
            List<ConnectorSplit> splits) {
        public FrozenRead {
            Objects.requireNonNull(selection);
            splits = List.copyOf(splits);
        }
    }

    /** Host-owned historical range callback, confined to the signed exact original inventory. */
    @FunctionalInterface
    interface FrozenRangeReader {
        byte[] read(MetadataReceipt original, long offset, int length) throws IOException;
    }

    /** Original host-owned bounded metadata read; there is no list or current-version discovery operation. */
    @FunctionalInterface
    interface MetadataReader {
        MetadataObject read(String exactUri, long maxBytes) throws IOException;
    }

    /** The original external route and explicit metadata object supplied by the current host owner. */
    record Selection(String externalRoot, String metadataUri, long version,
            String scopeSha256, long maxBytes) {
        public Selection {
            if (version <= 0 || !Sha256Digests.isSha256Hex(scopeSha256)
                    || maxBytes <= 0 || maxBytes > MAX_OBSERVATION_BYTES) {
                throw new IllegalArgumentException("Invalid external metadata observation selection");
            }
            var provider = StorageObjectScope.requireRemoteProvider(externalRoot);
            StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT), externalRoot, metadataUri);
        }

        /** Read a literal metadata object within the original scope and explicit byte reservation. */
        public MetadataObject read(MetadataReader reader, String uri, long limit) throws IOException {
            requireObjectUri(uri, externalRoot);
            if (limit <= 0 || limit > maxBytes) {
                throw new IllegalArgumentException("External metadata read exceeds its explicit observation budget");
            }
            var object = Objects.requireNonNull(reader.read(uri, limit));
            requireReceipt(object.receipt(), externalRoot);
            if (!uri.equals(object.receipt().uri()) || object.receipt().revision().sizeBytes() > limit) {
                throw new IOException("External metadata read differs from the selected object or byte limit");
            }
            return object;
        }

        /** Seal the decoded format identity and exact metadata receipts, never a data membership. */
        public Observation observed(String tableRoot, String schemaSha256, Optional<String> tableIdentity,
                String versionIdentity, List<MetadataReceipt> receipts) {
            return requireObservation(new Observation(tableRoot, version, schemaSha256,
                    tableIdentity, versionIdentity, receipts));
        }

        /** The host also checks these receipts against its independently collected exact reads. */
        public Observation requireObservation(Observation observation) {
            var provider = StorageObjectScope.requireRemoteProvider(externalRoot);
            StorageObjectScope.contained(provider.name().toLowerCase(java.util.Locale.ROOT),
                    externalRoot, observation.tableRoot());
            if (observation.version() != version || !metadataUri.equals(observation.receipts().get(0).uri())) {
                throw new IllegalArgumentException("External metadata observation differs from its explicit version");
            }
            var locations = new HashSet<String>();
            long total = 0;
            for (var receipt : observation.receipts()) {
                requireReceipt(receipt, observation.tableRoot());
                total = Math.addExact(total, receipt.revision().sizeBytes());
                if (!locations.add(receipt.uri()) || total > maxBytes) {
                    throw new IllegalArgumentException("External metadata observation exceeds its bounded inventory");
                }
            }
            return observation;
        }

        private void requireObjectUri(String uri, String root) {
            var provider = StorageObjectScope.requireRemoteProvider(externalRoot);
            StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT), root, uri);
        }

        private void requireReceipt(MetadataReceipt receipt, String root) {
            requireObjectUri(receipt.uri(), root);
            var provider = StorageObjectScope.requireRemoteProvider(externalRoot);
            if (receipt.revision().provider() != provider
                    || !Sha256Digests.equalSha256(scopeSha256, receipt.revision().scopeSha256())) {
                throw new IllegalArgumentException("External metadata receipt differs from the original storage route");
            }
        }
    }

    /** A real version-specific object receipt, not a mutable ETag or a table-membership proof. */
    record MetadataReceipt(String uri, ExactObjectRevision revision, String sha256) {
        public MetadataReceipt {
            Objects.requireNonNull(revision);
            var path = StorageObjectScope.canonical(revision.provider().name().toLowerCase(java.util.Locale.ROOT), uri);
            if (!path.getPath().substring(1).equals(revision.objectKey()) || revision.sizeBytes() <= 0
                    || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid external metadata object receipt");
            }
        }
    }

    record MetadataObject(MetadataReceipt receipt, byte[] bytes) {
        public MetadataObject {
            Objects.requireNonNull(receipt);
            if (bytes.length != receipt.revision().sizeBytes() || bytes.length > MAX_OBSERVATION_BYTES
                    || !Sha256Digests.matchesSha256(bytes, receipt.sha256())) {
                throw new IllegalArgumentException("External metadata content differs from its exact receipt");
            }
            bytes = bytes.clone();
        }

        @Override public byte[] bytes() { return bytes.clone(); }
    }

    /**
     * The format's observed immutable metadata identities. The first receipt is the explicit primary
     * metadata object; subsequent receipts are the exact schema objects actually decoded.
     * A format's version identity must not be misrepresented as a stable table UUID.
     */
    record Observation(String tableRoot, long version, String schemaSha256, Optional<String> tableIdentity,
            String versionIdentity, List<MetadataReceipt> receipts) {
        public Observation {
            Objects.requireNonNull(tableIdentity);
            receipts = List.copyOf(receipts);
            if (tableRoot == null || tableRoot.isBlank() || version <= 0 || !Sha256Digests.isSha256Hex(schemaSha256)
                    || tableIdentity.filter(value -> !boundedIdentity(value)).isPresent()
                    || !boundedIdentity(versionIdentity) || receipts.isEmpty() || receipts.size() > 2) {
                throw new IllegalArgumentException("Invalid external metadata observation");
            }
        }

        private static boolean boundedIdentity(String value) {
            return value != null && !value.isBlank() && value.length() <= 128
                    && value.codePoints().noneMatch(Character::isISOControl);
        }

        public String primaryMetadataSha256() {
            return receipts.get(0).sha256();
        }
    }
}
