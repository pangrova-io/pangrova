package org.pangrova.persistence.generation.api.generatedvalue;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.job.GenerationSubmissionAuthority;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;

import java.time.Instant;
import java.util.Objects;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Exact existing snapshot ledger owner for a generated-value generation, not an index attempt. */
@org.pangrova.common.api.annotation.Internal
public record GeneratedValueSnapshotPin(Reservation reservation, SnapshotPinState state, String jobId) {
    public GeneratedValueSnapshotPin {
        Objects.requireNonNull(reservation);
        Objects.requireNonNull(state);
    }

    /** The first real committed write and its immutable connector-selected source. */
    public record Source(String queryId, String commitFingerprint, String catalogDeploymentSha256,
            String format, String tableUuid, String location, String schemaFingerprint,
            String selectedIdentity, String ownerIdentity) {
        public Source {
            requireText(queryId, "original write execution");
            requireText(format, "physical table format");
            requireText(tableUuid, "physical table UUID");
            requireText(location, "physical table location");
            requireText(schemaFingerprint, "selected table schema");
            requireText(selectedIdentity, "selected read identity");
            if (!Sha256Digests.isSha256Hex(commitFingerprint)
                    || !Sha256Digests.isSha256Hex(catalogDeploymentSha256)
                    || !Sha256Digests.isSha256Hex(ownerIdentity)) {
                throw new IllegalArgumentException("Generated source requires its exact committed owner evidence");
            }
        }

        public GenerationDependencySet.NativeSourceIdentity proof() {
            return new GenerationDependencySet.NativeSourceIdentity(selectedIdentity, ownerIdentity);
        }

        /** Repeated independently committed writes never replace the first origin. */
        public boolean samePhysicalSource(Source other) {
            return Sha256Digests.equalSha256(catalogDeploymentSha256, other.catalogDeploymentSha256)
                    && format.equals(other.format) && tableUuid.equals(other.tableUuid)
                    && location.equals(other.location) && schemaFingerprint.equals(other.schemaFingerprint)
                    && selectedIdentity.equals(other.selectedIdentity)
                    && Sha256Digests.equalSha256(ownerIdentity, other.ownerIdentity);
        }
    }

    /** Stable independent generation owner; identity digest does not encode a pretend integer index ID. */
    public record Reservation(String tenantId, String artifactId, String generation, String sourceId,
            String sourceSnapshot, Source source, GenerationSubmissionAuthority authority, Instant createdAt) {
        public Reservation {
            requireText(tenantId, "tenant");
            requireText(artifactId, "generated artifact");
            requireText(sourceId, "source");
            requireText(sourceSnapshot, "source snapshot");
            if (!Sha256Digests.isSha256Hex(generation) || !tenantId.equals(authority.tenantId())) {
                throw new IllegalArgumentException("Generated snapshot owner differs from its exact generation");
            }
            Objects.requireNonNull(source);
            Objects.requireNonNull(createdAt);
        }

        /** Stable namespace of this independent logical generation. */
        public String ownerDigest() {
            var digest = Sha256Digests.sha256();
            Sha256Digests.updateUtf8Frame(digest, "generated-value-generation-v1");
            Sha256Digests.updateUtf8Frame(digest, tenantId);
            Sha256Digests.updateUtf8Frame(digest, artifactId);
            Sha256Digests.updateUtf8Frame(digest, generation);
            return java.util.HexFormat.of().formatHex(digest.digest());
        }

        public String pinOwner() {
            return org.pangrova.common.connector.SnapshotPinTags.generatedValueOwnerId(ownerDigest());
        }

        /** The same immutable generation and original effective source authority. */
        public boolean sameGeneration(Reservation other) {
            return tenantId.equals(other.tenantId) && artifactId.equals(other.artifactId)
                    && Sha256Digests.equalSha256(generation, other.generation) && sourceId.equals(other.sourceId)
                    && sourceSnapshot.equals(other.sourceSnapshot) && source.samePhysicalSource(other.source)
                    && authority.equals(other.authority);
        }

        public boolean sameOrigin(Reservation other) {
            return sameGeneration(other) && source.queryId().equals(other.source.queryId())
                    && Sha256Digests.equalSha256(source.commitFingerprint(), other.source.commitFingerprint());
        }
    }
}
