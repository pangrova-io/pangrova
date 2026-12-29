package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.MetadataReadSchema;

import java.time.Instant;

/**
 * A registered, typed, complete bounded metadata list. Each supported projection
 * defines its own result and overflow semantics. This is not a paged scan.
 */
@Internal
public abstract sealed class MetadataListRequest<R, E extends Exception> {
    private static final MetadataReadSchema SEMANTIC_STATUS = new MetadataReadSchema("semantic", "view-version-status", 1);

    private final MetadataReadSchema schema;

    private MetadataListRequest(MetadataReadSchema schema) {
        this.schema = schema;
    }

    public final MetadataReadSchema schema() {
        return schema;
    }

    abstract R execute(MetaClient client, MetaRoute route, Instant deadline, MetaCallDeadline workflow) throws E;

    /** Semantic business version summaries, with the original complete-list result. */
    public static MetadataListRequest<SemanticViewAuthorityClient.ReadResult, RuntimeException> semanticViewStatuses(
            MetadataReadSchema schema, SemanticViewAuthorityClient.Scope scope, int limit) {
        if (!SEMANTIC_STATUS.equals(schema)) {
            throw new IllegalArgumentException("Unsupported Semantic View status read schema");
        }
        return new SemanticStatuses(schema, scope, limit);
    }

    private static final class SemanticStatuses
            extends MetadataListRequest<SemanticViewAuthorityClient.ReadResult, RuntimeException> {
        private final SemanticViewAuthorityClient.Scope scope;
        private final int limit;

        private SemanticStatuses(MetadataReadSchema schema, SemanticViewAuthorityClient.Scope scope, int limit) {
            super(schema);
            this.scope = scope;
            this.limit = limit;
        }

        @Override
        SemanticViewAuthorityClient.ReadResult execute(
                MetaClient client, MetaRoute route, Instant deadline, MetaCallDeadline workflow) {
            return client.semanticViewAuthority(route).statuses(scope, limit, deadline, workflow);
        }
    }
}
