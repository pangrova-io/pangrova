package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetadataWriteSchema;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.FileSpaceSnapshot;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.MutationOutcome;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.StorageProfileSnapshot;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.FileSpaceAction;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.StorageProfileAction;

import java.time.Instant;

/**
 * A registered command whose existing typed driver owns submission and
 * confirmation together. It has no separate caller-side resolution operation.
 */
@Internal
public abstract sealed class MetadataConfirmedWriteRequest<P, E extends Exception>
        extends MetadataMutationRequest<P, E> {
    private static final MetadataWriteSchema STAGE_SUBMISSION =
            new MetadataWriteSchema("stage-import", "submission", 1);

    private static final MetadataWriteSchema FILE_SPACE_DEFINITION =
            new MetadataWriteSchema("file-space", "definition", 1);

    private static final MetadataWriteSchema STORAGE_PROFILE_DEFINITION =
            new MetadataWriteSchema("storage-profile", "definition", 1);

    private MetadataConfirmedWriteRequest(MetadataWriteSchema schema, Instant originalDeadline) {
        super(schema, originalDeadline);
    }

    /** Stage job submission, to be executed only by its already selected Stage driver. */
    public static StageSubmission stageSubmission(
            MetadataWriteSchema schema, SourceCoordinatorActor actor, ByteString original, Instant originalDeadline) {
        if (!STAGE_SUBMISSION.equals(schema)) {
            throw new IllegalArgumentException("Unsupported Stage import submission write schema");
        }
        return new StageSubmission(schema, actor, original, originalDeadline);
    }

    public static final class StageSubmission
            extends MetadataConfirmedWriteRequest<MutationOutcome<Long>, RuntimeException> {
        private final SourceCoordinatorActor actor;
        private final ByteString original;

        private StageSubmission(MetadataWriteSchema schema, SourceCoordinatorActor actor, ByteString original,
                Instant originalDeadline) {
            super(schema, originalDeadline);
            this.actor = actor;
            this.original = original;
        }

        MutationOutcome<Long> submitOn(StageImportAuthorityClient selected, MetaCallDeadline workflow) {
            return selected.submit(actor, original, originalDeadline(), workflow);
        }
    }

    /** The original Volume or Stage definition action on its already selected file registry driver. */
    public static FileSpaceDefinition fileSpaceDefinition(
            MetadataWriteSchema schema, SourceCoordinatorActor actor, FileSpaceAction action,
            ByteString operationId, Instant originalDeadline) {
        if (!FILE_SPACE_DEFINITION.equals(schema)) {
            throw new IllegalArgumentException("Unsupported file space definition write schema");
        }
        return new FileSpaceDefinition(schema, actor, action, operationId, originalDeadline);
    }

    public static final class FileSpaceDefinition
            extends MetadataConfirmedWriteRequest<MutationOutcome<FileSpaceSnapshot>, RuntimeException> {
        private final SourceCoordinatorActor actor;
        private final FileSpaceAction action;
        private final ByteString operationId;

        private FileSpaceDefinition(MetadataWriteSchema schema, SourceCoordinatorActor actor, FileSpaceAction action,
                ByteString operationId, Instant originalDeadline) {
            super(schema, originalDeadline);
            this.actor = actor;
            this.action = action;
            this.operationId = operationId;
        }

        MutationOutcome<FileSpaceSnapshot> mutateOn(FileRegistryAuthorityClient selected, MetaCallDeadline workflow) {
            return selected.mutateFileSpace(actor, action, operationId, originalDeadline(), workflow);
        }
    }

    /** The original non-secret storage-profile definition action on its already selected driver. */
    public static StorageProfileDefinition storageProfileDefinition(
            MetadataWriteSchema schema, SourceCoordinatorActor actor, StorageProfileAction action,
            ByteString operationId, Instant originalDeadline) {
        if (!STORAGE_PROFILE_DEFINITION.equals(schema)) {
            throw new IllegalArgumentException("Unsupported storage profile definition write schema");
        }
        return new StorageProfileDefinition(schema, actor, action, operationId, originalDeadline);
    }

    public static final class StorageProfileDefinition
            extends MetadataConfirmedWriteRequest<MutationOutcome<StorageProfileSnapshot>, RuntimeException> {
        private final SourceCoordinatorActor actor;
        private final StorageProfileAction action;
        private final ByteString operationId;

        private StorageProfileDefinition(MetadataWriteSchema schema, SourceCoordinatorActor actor,
                StorageProfileAction action, ByteString operationId, Instant originalDeadline) {
            super(schema, originalDeadline);
            this.actor = actor;
            this.action = action;
            this.operationId = operationId;
        }

        MutationOutcome<StorageProfileSnapshot> mutateOn(FileRegistryAuthorityClient selected,
                MetaCallDeadline workflow) {
            return selected.mutateStorageProfile(actor, action, operationId, originalDeadline(), workflow);
        }
    }
}
