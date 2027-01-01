package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity;
import org.pangrova.metastore.client.StageImportAuthorityClient.Member;
import org.pangrova.metastore.client.StageImportAuthorityClient.Owner;
import org.pangrova.metastore.client.StageImportAuthorityClient.Retained;
import org.pangrova.protocol.catalog.OriginalRetainedFile;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;
import org.pangrova.protocol.meta.v1.RetainedStageObservation;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Only the original published Lance child can supply a retained managed FILE root. */
final class MetaStageFileAuthority implements StageFileSnapshotAuthority {
    private static final HexFormat HEX = HexFormat.of();
    private final CoordinatorMetaRuntime runtime;
    private final SourceCatalogDeployment deployment;

    /** Non-Lance catalog adapters cannot request a FILE pin. */
    MetaStageFileAuthority() {
        runtime = null;
        deployment = null;
    }

    MetaStageFileAuthority(CoordinatorMetaRuntime runtime, CatalogDescriptor descriptor) {
        this.runtime = Objects.requireNonNull(runtime);
        deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(), descriptor.revision());
    }

    @Override
    public OriginalRetainedFile pinRetainedStageFile(Publication publication) {
        var held = lookup(publication.key(), publication.snapshot(), publication.owner(), publication.field(),
                publication.publicationId(), Optional.empty(), true);
        return publication.freeze(held.selection(), held.revision(), held.locator());
    }

    @Override
    public ExactObjectRevision pinRetainedStageFile(Selection selection) {
        return resolve(selection, true);
    }

    @Override
    public ExactObjectRevision requireRetainedStageFile(Selection selection) {
        return resolve(selection, false);
    }

    private ExactObjectRevision resolve(Selection selection, boolean pin) {
        requireInstalled();
        var member = new Member(selection.locatorSha256(), selection.contentSha256(), selection.bytes(),
                selection.mimeType());
        var held = lookup(selection.key(), selection.snapshot(), selection.owner(), selection.field(),
                selection.publicationId(), Optional.of(member), pin);
        if (!held.selection().equals(selection)) throw denied();
        return held.revision();
    }

    private void requireInstalled() {
        if (runtime == null) {
            throw new UnsupportedOperationException(
                    "Meta Stage FILE publication requires the original Meta published-FILE root owner");
        }
    }

    private record Held(Selection selection, ExactObjectRevision revision, String locator) {}

    private Held lookup(SourceTableKey key, AcceptedSourceSnapshot snapshot, ExecutionAnchor anchor,
            String field, UUID publication, Optional<Member> member, boolean pin) {
        requireInstalled();
        if (!snapshot.deployment().equals(deployment) || snapshot.acceptedOriginRevision() != deployment.revision()
                || !snapshot.namingScheme().equals("V2") || !key.tenant().equals(snapshot.tenant())
                || snapshot.exactRevisionScopeSha256().isEmpty()) throw denied();
        var source = new SourceIdentity(key.tenant(), deployment.catalog(), key.table().schema(), key.table().table(),
                snapshot.tableId(), snapshot.datasetUri(), deployment.incarnation(), snapshot.generation(),
                deployment.revision(), snapshot.exactRevisionScopeSha256());
        var owner = new Owner(anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken());
        var request = new Retained(anchor.executionId(), owner, source, snapshot.version(), snapshot.membershipId(),
                HEX.formatHex(snapshot.manifestSha256()), HEX.formatHex(snapshot.schemaSha256()),
                snapshot.manifestSize(), field, publication, member);
        var result = MetaFileRegistryCall.invoke(runtime, "resolve retained Stage FILE",
                (files, actor, end, workflow) -> files.stageImports().retained(actor, request, pin, end, workflow));
        if (!(result instanceof Found<RetainedStageObservation> found)) throw denied();
        var root = found.value();
        var locator = root.getLocator();
        if (!locator.startsWith("pangrova-blob://exact/" + Sha256Digests.sha256Hex(key.tenant()) + "/"
                + publication + "/")) throw denied();
        var content = HEX.formatHex(root.getContentSha256().toByteArray());
        if (!locator.endsWith("/" + content)) throw denied();
        var selected = new Selection(key, snapshot, anchor, field, publication, Sha256Digests.sha256Hex(locator),
                content, root.getSizeBytes(), root.getMimeType());
        var provider = switch (root.getProvider()) {
            case 1 -> StorageType.S3;
            case 2 -> StorageType.OSS;
            default -> throw denied();
        };
        var revision = new ExactObjectRevision(provider, HEX.formatHex(root.getBackendSha256().toByteArray()),
                root.getObjectKey(), root.getVersionId(), root.getSizeBytes());
        return new Held(selected, revision, locator);
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("No current authorized original Stage FILE hold");
    }
}
