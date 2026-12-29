package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetadataWriteSchema;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.MutationOutcome;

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
}
