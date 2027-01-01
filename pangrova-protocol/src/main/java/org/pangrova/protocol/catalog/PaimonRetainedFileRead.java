package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;

import java.net.URI;
import java.util.Objects;
import java.util.List;
import java.util.HashSet;

/**
 * Private original publication and selected immutable object receipt; this is neither a query
 * admission nor owner/drain proof. The SDK selects the file, Meta confirms its ordinal, and the
 * receiving Worker must independently reconstitute the exact admitted table-root storage route.
 */
@Internal
public record PaimonRetainedFileRead(PaimonRetainedPublication publication, Candidate candidate,
        List<CatalogObjectMembership.Receipt> members) {

    /** One exact membership transaction and one SDK metadata callback at most. */
    public static final int MAX_BATCH = 256;

    /** Prepared by the retained SDK file scan, not by a mutable name or client-supplied locator. */
    public record Candidate(List<Long> ordinals, DataSplit descriptor) {
        public boolean matchesFingerprint(SourceCatalogDeclaration declaration) {
            return CatalogDeploymentFingerprint.matches(
                    descriptor.getCatalog().getConfigurationFingerprint(), declaration);
        }

        public Candidate(long ordinal, DataSplit descriptor) {
            this(List.of(ordinal), descriptor);
        }

        public Candidate {
            ordinals = List.copyOf(ordinals);
            if (!"paimon".equals(Objects.requireNonNull(descriptor).getConnectorId())
                    || ordinals.isEmpty() || ordinals.size() > MAX_BATCH || ordinals.stream().anyMatch(i -> i < 0)
                    || new HashSet<>(ordinals).size() != ordinals.size()
                    || ExactSourceReadContract.memberRevisions(descriptor).size() != ordinals.size()) {
                throw new IllegalArgumentException("Invalid Paimon retained file candidate");
            }
        }

        /** Raw physical file callers cannot reinterpret a logical merge as one physical locator. */
        public long ordinal() {
            if (ExactSourceReadContract.isPaimonLogicalRead(descriptor)) {
                throw new IllegalArgumentException("Paimon merge has multiple logical input members");
            }
            return ordinals.get(0);
        }
    }

    public PaimonRetainedFileRead(PaimonRetainedPublication publication, Candidate candidate,
            CatalogObjectMembership.Receipt member) {
        this(publication, candidate, List.of(member));
    }

    public PaimonRetainedFileRead {
        Objects.requireNonNull(publication);
        Objects.requireNonNull(candidate);
        members = List.copyOf(members);
        var split = candidate.descriptor();
        var exacts = ExactSourceReadContract.memberRevisions(split);
        requirePublication(publication, candidate);
        if (exacts.size() != members.size()) {
            throw new IllegalArgumentException("Paimon selected members differ from accepted immutable membership");
        }
        var locations = ExactSourceReadContract.memberLocations(split);
        for (int i = 0; i < members.size(); i++) {
            requireMember(publication, members.get(i), exacts.get(i), locations.get(i));
        }
    }

    /** Existing physical file operations still require one independent whole-file receipt. */
    public CatalogObjectMembership.Receipt member() {
        if (ExactSourceReadContract.isPaimonLogicalRead(candidate.descriptor())) {
            throw new IllegalArgumentException("Paimon logical merge has no independent physical row locator");
        }
        return members.get(0);
    }

    private static void requireMember(PaimonRetainedPublication publication, CatalogObjectMembership.Receipt member,
            org.pangrova.common.file.ExactObjectRevision exact, String uri) {
        var scope = publication.root().scope();
        String scheme = URI.create(scope.tableRoot()).getScheme();
        StorageObjectScope.object(scheme, scope.tableRoot(), uri);
        if (!member.uri().equals(uri)
                || !scope.namespaceId().equals(member.namespaceId())
                || !Sha256Digests.equalSha256(member.namespaceId(), exact.scopeSha256())
                || !member.version().equals(exact.versionId()) || member.bytes() != exact.sizeBytes()
                || !scheme.equals(exact.provider().name().toLowerCase(java.util.Locale.ROOT))) {
            throw new IllegalArgumentException("Paimon selected file differs from accepted immutable membership");
        }
    }

    /** Promote the already certified private candidate with the original publication-scoped route. */
    public DataSplit submissionSplit() {
        var split = candidate.descriptor();
        var revision = ExactSourceReadContract.require(split);
        var ordinary = split.toBuilder().clearExactSourceRevision()
                .setSplitId(org.pangrova.protocol.source.DataSplitProtoCodec.stableSplitId(split.getConnectorId(),
                        split.getSourceId(), split.getSourceSnapshot(), split.getDataObjectId(),
                        split.getOpaqueLocation(), split.getStartOffset(), split.getLength())).build();
        return ExactSourceReadContract.attachPaimon(ordinary, revision, publication.root().scope().tableRoot());
    }

    private static void requirePublication(PaimonRetainedPublication publication, Candidate candidate) {
        var root = publication.root();
        var deployment = root.deployment();
        var split = candidate.descriptor();
        var catalog = split.getCatalog();
        var source = new QualifiedTableName(deployment.catalog(), root.schema(), root.table()).toString();
        var scan = split.getFileDetail().getPhysicalFileScan();
        boolean mixed = root.schemaId() == 1 && scan.getFileSchemaId() == 0
                && scan.getSchemaEvolution().getColumnMappingsCount() > 0
                && ExactSourceReadContract.isPaimonLogicalRead(split);
        if (candidate.ordinals().stream().anyMatch(ordinal -> ordinal >= publication.memberCount())
                || !deployment.catalog().equals(catalog.getCatalogName())
                || !deployment.incarnation().equals(catalog.getCatalogIncarnationId())
                || deployment.revision() != catalog.getCatalogRevision() || !source.equals(split.getSourceId())
                || !Long.toString(publication.snapshot()).equals(split.getSourceSnapshot())
                || (!mixed && root.schemaId() != scan.getFileSchemaId())) {
            throw new IllegalArgumentException("Paimon selected file differs from accepted publication");
        }
    }
}
