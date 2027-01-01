package org.pangrova.coordinator.file.importing;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.enums.FileColumnStorageMode;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.file.importing.enums.StageSubjectGuard;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.copy.CopySourceEndpointPolicy;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.file.api.profile.StorageProfileRevision;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceLayout;
import org.pangrova.file.api.space.FileSpaceLookup;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.profile.StorageProfileRegistry;
import org.pangrova.persistence.workflow.api.file.StageImportCurrentSelection;
import org.pangrova.persistence.workflow.api.file.StageImportDestinationBaseReader;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.authorization.StorageProfileAccessControl;
import org.pangrova.security.api.authorization.TableAccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.table.api.ownership.TableControlRecord;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

/** Resolves current application-level Stage, profile, subject, managed column and target authority. */
public final class StageImportCurrentAuthority implements StageImportJobService.Authority, StageImportCurrentSelection {
    public record Dependencies(FileSpaceLookup spaces, StorageProfileRegistry profiles, FileSpaceAuthority subjects,
            FileSpaceAccessControl fileAccess, StorageProfileAccessControl profileAccess,
            Function<UUID, Optional<TableControlRecord>> tables, TableAccessControl tableAccess,
            StageSubjectGuard subjectGuard) {
        public Dependencies {
            Objects.requireNonNull(subjectGuard, "subjectGuard");
        }

        private <T> T duringPublication(Supplier<T> check) {
            // The original store transaction already owns its publication
            // lock. Only independent FILE reads need another authority here.
            return switch (subjectGuard) {
                case PUBLICATION_TRANSACTION -> check.get();
                case FILE_AUTHORITY -> subjects.read(check);
            };
        }
    }

    public record Source(FileSpace stage, StorageProfileRevision profile, UserIdentity identity) {}

    private final Dependencies deps;
    private final StageImportDestinationBaseReader bases;

    @FunctionalInterface
    public interface Declaration {
        ConnectorTableMetadata resolve(TableControlRecord table, UserIdentity actor);
    }

    private final Declaration declaration;
    private final String managedBackendSha256;
    private final StagePublicationMode publicationMode;
    private final boolean exactConfigured;

    /** Uses current file, table, catalog and backend authorities; no caller-supplied provider credentials. */
    public StageImportCurrentAuthority(Dependencies deps, StageImportDestinationBaseReader bases,
            CatalogReadAccess catalogs, String managedBackendSha256, StagePublicationMode publicationMode) {
        this(deps, bases, declaration(catalogs), managedBackendSha256, publicationMode, false);
    }

    /** Explicit private qualification owner; does not retain the installed signing key. */
    public static StageImportCurrentAuthority privateExact(Dependencies deps, StageImportDestinationBaseReader bases,
            CatalogReadAccess catalogs, ObjectLocation destination, ManagedFileCapabilityKeyring keys) {
        String backend = destination.revisionScopeSha256();
        Objects.requireNonNull(keys);
        return new StageImportCurrentAuthority(deps, bases, declaration(catalogs), backend,
                StagePublicationMode.EXACT_VERSIONED, true);
    }

    /** Uses one exact Meta target and its authoritative FILE declaration. */
    public static StageImportCurrentAuthority governed(Dependencies deps, StageImportDestinationBaseReader bases,
            Declaration declaration, String backend) {
        return new StageImportCurrentAuthority(deps, bases, declaration, backend,
                StagePublicationMode.GOVERNED_CONTENT, false);
    }

    public static StageImportCurrentAuthority exact(Dependencies deps, StageImportDestinationBaseReader bases,
            Declaration declaration, ObjectLocation destination, ManagedFileCapabilityKeyring keys) {
        Objects.requireNonNull(keys);
        return new StageImportCurrentAuthority(deps, bases, declaration, destination.revisionScopeSha256(),
                StagePublicationMode.EXACT_VERSIONED, true);
    }

    private StageImportCurrentAuthority(Dependencies deps, StageImportDestinationBaseReader bases,
            Declaration declaration, String managedBackendSha256, StagePublicationMode publicationMode,
            boolean exactConfigured) {
        this.deps = Objects.requireNonNull(deps);
        this.bases = Objects.requireNonNull(bases);
        this.declaration = Objects.requireNonNull(declaration);
        if (!Sha256Digests.isSha256Hex(managedBackendSha256)) throw denied();
        this.managedBackendSha256 = managedBackendSha256;
        this.publicationMode = Objects.requireNonNull(publicationMode);
        this.exactConfigured = exactConfigured;
    }

    /** The HTTP request must pin the same subject scope used for source and profile checks. */
    public FileSpaceAuthority subjects() {
        return Objects.requireNonNull(deps.subjects(), "Stage requires FILE authority");
    }

    @Override
    public StageImportJobStore.Submission resolve(String tenantId, UserIdentity authenticated,
            StageImportRequest request) {
        if (publicationMode == StagePublicationMode.EXACT_VERSIONED && !exactConfigured) throw denied();
        return deps.subjects().read(() -> {
            var source = resolveSource(request.stageId(), tenantId, authenticated);
            var target = resolveDestination(request.destinationTableId().toString(), source.identity());
            var destination = destination(target, source.identity(), true, -1);
            request.selection().relativePaths().forEach(StageImportManifest::mimeType);
            return new StageImportJobStore.Submission(request.importId(), tenantId,
                    source.identity().principal(), source.stage().id(), source.stage().updatedAt(),
                    source.profile().profile().name(), UUID.fromString(source.profile().incarnationId()),
                    source.profile().revision(), destination, managedBackendSha256, publicationMode,
                    request.selection());
        });
    }

    @Override
    public UserIdentity current(StageImportJobStore.Submission submission) {
        return deps.subjects().read(() -> resolveCurrentSubmission(submission).identity());
    }

    @Override
    public UserIdentity currentDiscovery(StageImportJobStore.Submission submission) {
        return deps.duringPublication(() -> resolveCurrentSubmission(submission).identity());
    }

    private CurrentTarget resolveCurrentSubmission(StageImportJobStore.Submission submission) {
        var source = resolveSource(submission.stageId(), submission.tenantId(),
                new UserIdentity(submission.principal(), java.util.Set.of(),
                        java.util.Map.of("tenant_id", submission.tenantId()), java.time.Instant.EPOCH));
        if (!source.stage().updatedAt().equals(submission.stageRevision())
                || !source.profile().profile().name().equals(submission.profileName())
                || !source.profile().incarnationId().equals(submission.profileIncarnation().toString())
                || source.profile().revision() != submission.profileRevision()
                || !managedBackendSha256.equals(submission.backendSha256())
                || publicationMode != submission.publicationMode()) {
            throw denied();
        }
        var target = resolveDestination(submission.destination().tableId(), source.identity());
        if (!destination(target, source.identity(), false, submission.destination().baseVersion())
                .equals(submission.destination())) {
            throw denied();
        }
        return new CurrentTarget(source.identity(), target);
    }

    @Override
    public long currentBaseVersion(StageImportJobStore.Submission submission) {
        return deps.subjects().read(() -> {
            var current = resolveCurrentSubmission(submission);
            long base = bases.currentBase(current.table(), submission.tenantId());
            if (base < 0) throw denied();
            return base;
        });
    }

    private StageImportJobStore.Destination destination(TableControlRecord target, UserIdentity actor,
            boolean captureBase, long baseVersion) {
        String tenantId = actor.attributes().get("tenant_id");
        var actual = declaration.resolve(target, actor);
        var fileColumns = managedFileColumns(actual);
        // The public operation addresses one unambiguous managed FILE column.
        if (fileColumns.size() != 1) throw denied();
        long version = baseVersion;
        if (captureBase) {
            version = bases.currentBase(target, tenantId);
        }
        return new StageImportJobStore.Destination(target.tableId().toString(),
                new StageImportRows.Target(target.catalog(), target.schema(), target.table(), fileColumns.get(0)),
                target.formatTableUuid(), target.catalogIncarnationId(), target.catalogRevision(), version);
    }

    private static Declaration declaration(CatalogReadAccess catalogs) {
        Objects.requireNonNull(catalogs);
        return (target, actor) -> {
            String tenantId = actor.attributes().get("tenant_id");
            var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext(actor.principal(),
                    target.catalog(), target.schema(), null, null, java.util.Map.of(), tenantId, null, null));
            var metadata = catalogs.getCatalog(target.catalog()).getMetadata(session);
            var key = new SchemaTableName(target.schema(), target.table());
            var handle = metadata.getTableHandle(session, key);
            if (handle == null) throw denied();
            return metadata.getTableMetadata(session, handle);
        };
    }

    private static java.util.List<String> managedFileColumns(ConnectorTableMetadata metadata) {
        try {
            return metadata.fileColumns().stream()
                    .filter(column -> column.storage() == FileColumnStorageMode.MANAGED)
                    .map(FileColumnDeclaration::columnName).toList();
        } catch (IllegalArgumentException malformedDeclaration) {
            throw denied();
        }
    }

    /** A Worker redemption rechecks the exact Stage and profile after the store transaction has returned. */
    public Source resolveStage(StageImportManifest manifest, UserIdentity identity) {
        return deps.subjects().read(() -> selectedStage(manifest, identity));
    }

    private Source selectedStage(StageImportManifest manifest, UserIdentity identity) {
        if (identity == null || !manifest.principal().equals(identity.principal())) throw denied();
        var source = resolveSource(manifest.stageId(), manifest.tenantId(), identity);
        if (!source.stage().updatedAt().equals(manifest.stageRevision())
                || !source.profile().profile().name().equals(manifest.profileName())
                || !source.profile().incarnationId().equals(manifest.profileIncarnation().toString())
                || source.profile().revision() != manifest.profileRevision()
                || !managedBackendSha256.equals(manifest.backendSha256())
                || publicationMode != manifest.publicationMode()) {
            throw denied();
        }
        return source;
    }

    private Source resolveSource(UUID stageId, String tenantId, UserIdentity identity) {
        var stage = deps.spaces().find(stageId).filter(value -> value.type() == FileSpaceType.STAGE
                && value.external()).orElseThrow(StageImportCurrentAuthority::denied);
        if (identity == null || identity.attributes().containsKey("tenant_id")
                && !tenantId.equals(identity.attributes().get("tenant_id"))) {
            throw denied();
        }
        var durable = new UserIdentity(identity.principal(), java.util.Set.of(),
                java.util.Map.of("tenant_id", tenantId), identity.authenticatedAt());
        var subject = deps.subjects().resolve(durable, stage);
        if (!tenantId.equals(subject.attributes().get("tenant_id"))
                || !identity.principal().equals(subject.principal())) {
            throw denied();
        }
        deps.fileAccess().checkCanUseStage(subject, stage.catalog(), stage.schema(), stage.name());
        deps.fileAccess().checkCanReadStage(subject, stage.catalog(), stage.schema(), stage.name());
        var revision = deps.profiles().getCurrentRevision(stage.storageProfile())
                .orElseThrow(StageImportCurrentAuthority::denied);
        if (revision.profile().type() != org.pangrova.common.enums.StorageType.S3
                || !revision.profile().credentials().isEmpty()) {
            throw denied();
        }
        deps.profileAccess().checkCanReadStorageProfile(subject, revision.profile().name());
        CopySourceEndpointPolicy.require(revision.profile().endpoint(), false);
        return new Source(stage, revision, subject);
    }

    /** External sources remain read-only; the managed destination is the admitted stable table identity. */
    public TableControlRecord resolveDestination(StageImportManifest manifest, UserIdentity subject) {
        return resolveDestination(manifest.destinationTableId(), subject);
    }

    private TableControlRecord resolveDestination(String destinationTableId, UserIdentity subject) {
        UUID id;
        try {
            id = UUID.fromString(destinationTableId);
        } catch (IllegalArgumentException malformed) {
            throw denied();
        }
        var target = deps.tables().apply(id).filter(table -> table.isUsable()
                && ConnectorFormat.LANCE.formatName().equalsIgnoreCase(table.format())
                && table.formatTableUuid() != null
                && table.catalogIncarnationId() != null && table.catalogRevision() != null)
                .orElseThrow(StageImportCurrentAuthority::denied);
        deps.tableAccess().checkCanInsertIntoTable(subject, target.catalog(), target.schema(), target.table());
        return target;
    }

    @Override
    public StagePublicationMode publicationMode() {
        return publicationMode;
    }

    @Override
    public CurrentTarget resolveCurrent(StageImportManifest manifest, UserIdentity identity) {
        return deps.duringPublication(() -> {
            var source = selectedStage(manifest, identity);
            return new CurrentTarget(source.identity(), resolveDestination(manifest, source.identity()));
        });
    }

    @Override
    public StageImportJobStore.Destination describe(CurrentTarget current, long baseVersion) {
        return destination(current.table(), current.identity(), false, baseVersion);
    }

    /** Resolve the current authorized Stage root once through the shared FILE layout and object-location SPI. */
    public ObjectLocation sourceLocation(Source source, StageImportManifest.Source entry) {
        var profile = source.profile().profile();
        try {
            var location = new ObjectLocation(profile, FileSpaceLayout.externalBaseKey(source.stage(), profile));
            location.key(entry.relativePath());
            return location;
        } catch (PangrovaException invalidLocation) {
            throw denied();
        }
    }


    private static AccessDeniedException denied() {
        return new AccessDeniedException("Exact Stage source or accepted write authority is not established");
    }
}
