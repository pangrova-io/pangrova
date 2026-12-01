package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;

import java.net.URI;
import java.util.Objects;

/**
 * Private original publication and selected immutable object receipt; this is neither a query
 * admission nor owner/drain proof. The SDK selects the file, PG confirms its ordinal, and the
 * receiving Worker must independently reconstitute the exact admitted table-root storage route.
 */
@Internal
public record PaimonRetainedFileRead(PaimonRetainedPublication publication, Candidate candidate,
        CatalogObjectMembership.Receipt member) {

    /** Prepared by the retained SDK file scan, not by a mutable name or client-supplied locator. */
    public record Candidate(long ordinal, DataSplit descriptor) {
        public Candidate {
            if (ordinal < 0 || !"paimon".equals(Objects.requireNonNull(descriptor).getConnectorId())) {
                throw new IllegalArgumentException("Invalid Paimon retained file candidate");
            }
            ExactSourceReadContract.require(descriptor);
        }
    }

    public PaimonRetainedFileRead {
        Objects.requireNonNull(publication);
        Objects.requireNonNull(candidate);
        Objects.requireNonNull(member);
        var root = publication.root();
        var split = candidate.descriptor();
        var exact = ExactSourceReadContract.require(split);
        requirePublication(publication, candidate);
        CatalogObjectScope.object(URI.create(root.scope().tableRoot()).getScheme(),
                root.scope().tableRoot(), split.getOpaqueLocation());
        if (!member.uri().equals(split.getOpaqueLocation())
                || !root.scope().namespaceId().equals(member.namespaceId())
                || !Sha256Digests.equalSha256(member.namespaceId(), exact.scopeSha256())
                || !member.version().equals(exact.versionId()) || member.bytes() != exact.sizeBytes()) {
            throw new IllegalArgumentException("Paimon selected file differs from accepted immutable membership");
        }
    }

    private static void requirePublication(PaimonRetainedPublication publication, Candidate candidate) {
        var root = publication.root();
        var deployment = root.deployment();
        var split = candidate.descriptor();
        var catalog = split.getCatalog();
        var source = new QualifiedTableName(deployment.catalog(), root.schema(), root.table()).toString();
        if (candidate.ordinal() >= publication.memberCount()
                || !deployment.catalog().equals(catalog.getCatalogName())
                || !deployment.incarnation().equals(catalog.getCatalogIncarnationId())
                || deployment.revision() != catalog.getCatalogRevision() || !source.equals(split.getSourceId())
                || !Long.toString(publication.snapshot()).equals(split.getSourceSnapshot())
                || root.schemaId() != split.getFileDetail().getPhysicalFileScan().getFileSchemaId()) {
            throw new IllegalArgumentException("Paimon selected file differs from accepted publication");
        }
    }
}
