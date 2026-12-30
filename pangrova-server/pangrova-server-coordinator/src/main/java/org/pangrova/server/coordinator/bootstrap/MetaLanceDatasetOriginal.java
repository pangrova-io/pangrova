package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.DatasetPhysicalLocator;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.SourceCatalogAclView;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.util.HexFormat;
import java.util.Optional;
import java.util.OptionalLong;

import static org.pangrova.server.coordinator.bootstrap.MetaDatasetLifecycle.require;

/** Binds one newly sealed OSS tensor partition directory to the exact held ordinary SDK publication.
 * The carrier roster is not a partition count. Reopening a sealed directory does not enumerate the source. */
final class MetaLanceDatasetOriginal {
    private final SourceSnapshotCodec.PublicationIdentity original;
    private final long rows;
    private int partitions;
    private long observedRows;

    private MetaLanceDatasetOriginal(LanceDeclarationClient.Source source) {
        var selected = source.head();
        var parent = selected.parent().orElseThrow();
        original = new SourceSnapshotCodec.PublicationIdentity(selected.version(), parent.fingerprint(),
                parent.manifest().sha256(), HexFormat.of().formatHex(selected.schema().toByteArray()));
        rows = selected.rows();
        require(parent.manifest().revision().provider() == StorageType.OSS
                && (rows != 0 || source.data().isEmpty())
                && source.data().stream().allMatch(f -> f.revision().provider() == StorageType.OSS
                        && f.revision().scopeSha256().equals(selected.storageScope())));
    }

    static MetaLanceDatasetOriginal open(MetaDatasetLifecycle.Edit edit, String scope) {
        var dataset = edit.before();
        var row = dataset.row();
        require(row.holds().size() == 1 && row.holds().get(0).lance().isPresent());
        var source = edit.definition().source();
        String[] name = source.id().split("\\.", -1);
        require(name.length == 3 && row.holds().get(0).source().equals(source.id()));
        var call = edit.call();
        var runtime = call.runtime();
        var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, name[0], name[1], name[2]);
        var permission = runtime.sourceCatalogAuthority().readCatalogAcl(row.key().tenant(), row.principal(),
                Optional.of(check), OptionalLong.of(dataset.authorizationRevision()), call.deadline(), call.workflow());
        if (!(permission instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl acl)
                || !acl.observation().authorized()) throw new SecurityException("Original Dataset source is no longer visible");
        var catalog = acl.observation().findCatalog(name[0]).orElseThrow();
        require("lance".equals(catalog.provider()));
        var target = new LanceDeclarationClient.Name(row.key().tenant(), row.principal(), dataset.authorizationRevision(),
                name[0], catalog.incarnation(), catalog.revision(), name[1], name[2]);
        var client = runtime.sourcePublicationAuthority().lanceDeclarations();
        var actor = runtime.sourceActor(call.deadline());
        var current = client.read(actor, target, call.deadline(), call.workflow());
        require(current.physicalId().equals(source.uuid()) && current.uri().equals(source.location())
                && current.storageScope().equals(scope));
        var held = client.datasetMembers(actor, target, current, dataset, call.deadline(), call.workflow());
        acl.requireLive();
        return new MetaLanceDatasetOriginal(held);
    }

    void accept(DatasetPhysicalLocator member) {
        if (!(member instanceof DatasetPhysicalLocator.ManifestPartition split)
                || !original.equals(split.publication()) || rows == 0)
            throw new IllegalStateException("Physical partition differs from the held Lance publication");
        observedRows = Math.addExact(observedRows, split.physicalRows());
        partitions = Math.incrementExact(partitions);
        require(observedRows <= rows);
    }

    void finish(DatasetPhysicalManifest.Header header) {
        require(header.memberCount() == partitions && (rows != 0 || partitions == 0));
    }
}
