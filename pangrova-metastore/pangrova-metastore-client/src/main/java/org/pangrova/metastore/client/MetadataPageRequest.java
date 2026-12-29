package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.MetadataPage;
import org.pangrova.metastore.api.MetadataReadSchema;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;

import java.io.IOException;
import java.time.Instant;
import java.util.Optional;

/**
 * A registered, typed cursor page on an existing selected Meta read. Unlike a
 * complete list, the page preserves its continuation and observation expiry.
 * Each projection retains its complete result type and checked error contract.
 */
@Internal
public abstract sealed class MetadataPageRequest<P, E extends Exception> {
    private static final MetadataReadSchema RUNNING_STREAMS = new MetadataReadSchema("streaming", "running-streams", 1);

    private static final MetadataReadSchema QUALITY_RULES = new MetadataReadSchema("quality", "rules", 1);

    private final MetadataReadSchema schema;

    private MetadataPageRequest(MetadataReadSchema schema) {
        this.schema = schema;
    }

    public final MetadataReadSchema schema() {
        return schema;
    }

    abstract P execute(MetaClient client, MetaRoute route, Instant deadline, MetaCallDeadline workflow) throws E;

    /** The original running stream enumeration, with its original maintenance selection. */
    public static MetadataPageRequest<MetadataPage<StreamCheckpointClient.Current, ByteString>, IOException>
            runningStreams(MetadataReadSchema schema, CoordinatorProcessFence holder, long term,
                    Optional<ByteString> after) {
        if (!RUNNING_STREAMS.equals(schema)) {
            throw new IllegalArgumentException("Unsupported running stream page schema");
        }
        return new RunningStreams(schema, holder, term, after);
    }

    private static final class RunningStreams
            extends MetadataPageRequest<MetadataPage<StreamCheckpointClient.Current, ByteString>, IOException> {
        private final CoordinatorProcessFence holder;
        private final long term;
        private final Optional<ByteString> after;

        private RunningStreams(MetadataReadSchema schema, CoordinatorProcessFence holder, long term,
                Optional<ByteString> after) {
            super(schema);
            this.holder = holder;
            this.term = term;
            this.after = after;
        }

        @Override
        MetadataPage<StreamCheckpointClient.Current, ByteString> execute(
                MetaClient client, MetaRoute route, Instant deadline, MetaCallDeadline workflow) throws IOException {
            return client.streamDefinitions(route).checkpoints().discover(holder, term, after, deadline, workflow);
        }
    }

    /** One original Quality Rule listing page, including its rule revision or unavailable result. */
    public static MetadataPageRequest<QualityRuleAuthorityClient.ReadResult, RuntimeException> qualityRules(
            MetadataReadSchema schema, QualityRuleAuthorityClient.Scope scope, long catalogRevision,
            Optional<QualityRuleAuthorityClient.Cursor> after, int limit) {
        if (!QUALITY_RULES.equals(schema)) {
            throw new IllegalArgumentException("Unsupported quality rules page schema");
        }
        return new QualityRules(schema, scope, catalogRevision, after, limit);
    }

    private static final class QualityRules
            extends MetadataPageRequest<QualityRuleAuthorityClient.ReadResult, RuntimeException> {
        private final QualityRuleAuthorityClient.Scope scope;
        private final long catalogRevision;
        private final Optional<QualityRuleAuthorityClient.Cursor> after;
        private final int limit;

        private QualityRules(MetadataReadSchema schema, QualityRuleAuthorityClient.Scope scope, long catalogRevision,
                Optional<QualityRuleAuthorityClient.Cursor> after, int limit) {
            super(schema);
            this.scope = scope;
            this.catalogRevision = catalogRevision;
            this.after = after;
            this.limit = limit;
        }

        @Override
        QualityRuleAuthorityClient.ReadResult execute(
                MetaClient client, MetaRoute route, Instant deadline, MetaCallDeadline workflow) {
            return client.qualityRuleAuthority(route).read(scope, catalogRevision, after, limit, deadline, workflow);
        }
    }
}
