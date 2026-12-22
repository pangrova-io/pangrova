package org.pangrova.query.api.journal;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;

import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Exact source memberships carried by one canonical network task attempt. */
@Experimental
public record ManagedSourceReadSet(String attemptSha256, List<Membership> memberships,
        @JsonInclude(JsonInclude.Include.NON_EMPTY) List<PaimonMembership> paimonMemberships) {
    private static final int MAX_MEMBERSHIPS = 4096;
    private static final int MAX_IDENTITY_LENGTH = 8192;

    /** Existing Lance root serialization remains unchanged. */
    public ManagedSourceReadSet(String attemptSha256, List<Membership> memberships) {
        this(attemptSha256, memberships, List.of());
    }

    public ManagedSourceReadSet {
        paimonMemberships = paimonMemberships == null ? List.of() : List.copyOf(paimonMemberships);
        if (!Sha256Digests.isSha256Hex(attemptSha256) || memberships == null
                || (memberships.isEmpty() && paimonMemberships.isEmpty())
                || (long) memberships.size() + paimonMemberships.size() > MAX_MEMBERSHIPS) {
            throw new IllegalArgumentException("Invalid managed source read membership set");
        }
        memberships = List.copyOf(memberships).stream().sorted(Comparator.comparing(Membership::fingerprint)).toList();
        paimonMemberships = paimonMemberships.stream().sorted(Comparator.comparing(PaimonMembership::fingerprint))
                .toList();
        if (memberships.stream().map(Membership::fingerprint).distinct().count() != memberships.size()
                || paimonMemberships.stream().map(PaimonMembership::fingerprint).distinct().count()
                        != paimonMemberships.size()) {
            throw new IllegalArgumentException("Invalid managed source read membership set");
        }
    }

    /** An immutable snapshot of the canonical membership sequence. */
    @Override public List<Membership> memberships() { return List.copyOf(memberships); }
    @Override public List<PaimonMembership> paimonMemberships() { return List.copyOf(paimonMemberships); }

    /** Paimon authority binds the exact publication to its immutable SDK schema. */
    public record PaimonMembership(String catalog, String incarnation, long revision, String tenant,
            UUID tableUuid, String branch, String schema, String table, String tableRoot, String storageNamespace,
            long schemaId, String schemaFingerprint, UUID referenceRevision, long snapshot, String fingerprint,
            String requestSha256, String membershipSha256, long memberCount, String schemaUri, String seedSha256) {
        public PaimonMembership {
            Objects.requireNonNull(tableUuid);
            Objects.requireNonNull(referenceRevision);
            if (revision <= 0 || snapshot <= 0 || schemaId < 0 || schemaId > 1 || memberCount <= 0
                    || (schemaId == 1 && (!tableRoot.startsWith("s3://")
                        || !schemaUri.equals(tableRoot + "/schema/schema-1")))
                    || !"main".equals(branch)) {
                throw new IllegalArgumentException("Invalid Paimon task source revision");
            }
            for (String identity : List.of(catalog, incarnation, tenant, schema, table, tableRoot, schemaUri)) {
                if (identity.isBlank() || identity.length() > MAX_IDENTITY_LENGTH) {
                    throw new IllegalArgumentException("Invalid Paimon task source identity");
                }
            }
            for (String digest : List.of(storageNamespace, schemaFingerprint, fingerprint, requestSha256,
                    membershipSha256, seedSha256)) {
                if (!Sha256Digests.isSha256Hex(digest)) {
                    throw new IllegalArgumentException("Invalid Paimon task source digest");
                }
            }
        }
    }

    public record Membership(String catalog, String incarnation, long revision, String tenant, String tableId,
            long generation, String datasetUri, long version, String fingerprint, long originRevision,
            String manifestPath, String manifestSha256, String schemaSha256, long manifestSize, String namingScheme,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String exactRevisionScopeSha256) {
        public Membership(String catalog, String incarnation, long revision, String tenant, String tableId,
                long generation, String datasetUri, long version, String fingerprint, long originRevision,
                String manifestPath, String manifestSha256, String schemaSha256, long manifestSize,
                String namingScheme) {
            this(catalog, incarnation, revision, tenant, tableId, generation, datasetUri, version, fingerprint,
                    originRevision, manifestPath, manifestSha256, schemaSha256, manifestSize, namingScheme, "");
        }
        public Membership {
            Objects.requireNonNull(catalog);
            Objects.requireNonNull(incarnation);
            Objects.requireNonNull(tenant);
            Objects.requireNonNull(tableId);
            Objects.requireNonNull(datasetUri);
            Objects.requireNonNull(manifestPath);
            Objects.requireNonNull(namingScheme);
            // Old persisted journal JSON did not carry this optional proof.
            exactRevisionScopeSha256 = Objects.requireNonNullElse(exactRevisionScopeSha256, "");
            AcceptedSourceSnapshot.requireAcceptedRevisionScope(datasetUri, exactRevisionScopeSha256, version,
                    namingScheme, originRevision, revision);
            if (!Sha256Digests.isSha256Hex(fingerprint) || !Sha256Digests.isSha256Hex(manifestSha256)
                    || !Sha256Digests.isSha256Hex(schemaSha256) || revision <= 0 || originRevision <= 0
                    || originRevision > revision || generation <= 0 || version <= 0 || manifestSize <= 0) {
                throw new IllegalArgumentException("Invalid exact managed source read identity");
            }
        }

        /** Copies exact immutable membership metadata from the connector-owned source proof. */
        public static Membership from(AcceptedSourceSnapshot source) {
            var hex = HexFormat.of();
            return new Membership(source.deployment().catalog(), source.deployment().incarnation(),
                    source.deployment().revision(), source.tenant(), source.tableId(), source.generation(),
                    source.datasetUri(), source.version(), source.membershipId(), source.acceptedOriginRevision(),
                    source.manifestRelativePath(), hex.formatHex(source.manifestSha256()),
                    hex.formatHex(source.schemaSha256()), source.manifestSize(), source.namingScheme(),
                    source.exactRevisionScopeSha256());
        }
    }
}
