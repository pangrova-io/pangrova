package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.MetadataReadSchema;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * A registered, typed, complete bounded metadata list. Each supported projection
 * defines its own result and overflow semantics. This is not a paged scan.
 */
@Internal
public abstract sealed class MetadataListRequest<R, E extends Exception>
        extends MetadataBoundedListRequest<R, E> {
    private static final MetadataReadSchema SEMANTIC_STATUS =
            new MetadataReadSchema("semantic", "view-version-status", 1);

    private static final MetadataReadSchema STREAM_DEFINITIONS =
            new MetadataReadSchema("streaming", "stream-definitions", 1);

    private static final MetadataReadSchema MATERIALIZATION_PUBLICATIONS =
            new MetadataReadSchema("materialization", "publications", 1);

    private MetadataListRequest(MetadataReadSchema schema) {
        super(schema);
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

    /** Exact stream name or the original complete bounded list of stream definitions. */
    public static MetadataListRequest<List<StreamDefinitionClient.Definition>, IOException> streamDefinitions(
            MetadataReadSchema schema, StreamDefinitionClient.Scope scope, Optional<String> name) {
        if (!STREAM_DEFINITIONS.equals(schema)) {
            throw new IllegalArgumentException("Unsupported stream definitions read schema");
        }
        return new StreamDefinitions(schema, scope, name);
    }

    private static final class StreamDefinitions
            extends MetadataListRequest<List<StreamDefinitionClient.Definition>, IOException> {
        private final StreamDefinitionClient.Scope scope;
        private final Optional<String> name;

        private StreamDefinitions(MetadataReadSchema schema, StreamDefinitionClient.Scope scope,
                Optional<String> name) {
            super(schema);
            this.scope = scope;
            this.name = name;
        }

        @Override
        List<StreamDefinitionClient.Definition> execute(
                MetaClient client, MetaRoute route, Instant deadline, MetaCallDeadline workflow) throws IOException {
            return client.streamDefinitions(route).read(scope, name, deadline, workflow);
        }
    }

    /** Complete bounded directory of current materialization publications and declarations. */
    public static MetadataListRequest<MaterializationAuthorityClient.Result, RuntimeException>
            materializationPublications(MetadataReadSchema schema, MaterializationAuthorityClient.Scope scope) {
        if (!MATERIALIZATION_PUBLICATIONS.equals(schema)) {
            throw new IllegalArgumentException("Unsupported materialization publications read schema");
        }
        return new MaterializationPublications(schema, scope, Optional.empty());
    }

    /** Refresh attempts and their current visible declarations, selected in one publication cut. */
    public static MetadataListRequest<MaterializationAuthorityClient.Result, RuntimeException>
            materializationRefreshHistory(MetadataReadSchema schema, MaterializationAuthorityClient.Scope scope,
                    Optional<MaterializationAuthorityClient.Name> object, int limit) {
        if (!MATERIALIZATION_PUBLICATIONS.equals(schema)) {
            throw new IllegalArgumentException("Unsupported materialization publications read schema");
        }
        return new MaterializationPublications(schema, scope,
                Optional.of(new MaterializationAuthorityClient.HistorySelection(object, limit,
                        org.pangrova.protocol.meta.v1.MaterializationHistoryRequest.Kind.REFRESH)));
    }

    /** Generation deferrals and their current visible declarations, selected in one publication cut. */
    public static MetadataListRequest<MaterializationAuthorityClient.Result, RuntimeException>
            materializationGcHistory(MetadataReadSchema schema, MaterializationAuthorityClient.Scope scope,
                    Optional<MaterializationAuthorityClient.Name> object, int limit) {
        if (!MATERIALIZATION_PUBLICATIONS.equals(schema)) {
            throw new IllegalArgumentException("Unsupported materialization publications read schema");
        }
        return new MaterializationPublications(schema, scope,
                Optional.of(new MaterializationAuthorityClient.HistorySelection(object, limit,
                        org.pangrova.protocol.meta.v1.MaterializationHistoryRequest.Kind.GC)));
    }

    public static MetadataListRequest<MaterializationAuthorityClient.Result,RuntimeException> materializationDependencyHistory(
            MetadataReadSchema schema,MaterializationAuthorityClient.Scope scope,Optional<MaterializationAuthorityClient.Name> object,int limit){
        if(!MATERIALIZATION_PUBLICATIONS.equals(schema))throw new IllegalArgumentException("Unsupported materialization publications read schema");
        return new MaterializationPublications(schema,scope,Optional.of(new MaterializationAuthorityClient.HistorySelection(
                object,limit,org.pangrova.protocol.meta.v1.MaterializationHistoryRequest.Kind.DEPENDENCIES)));
    }

    private static final class MaterializationPublications
            extends MetadataListRequest<MaterializationAuthorityClient.Result, RuntimeException> {
        private final MaterializationAuthorityClient.Scope scope;
        private final Optional<MaterializationAuthorityClient.HistorySelection> history;

        private MaterializationPublications(MetadataReadSchema schema, MaterializationAuthorityClient.Scope scope,
                Optional<MaterializationAuthorityClient.HistorySelection> history) {
            super(schema);
            this.scope = scope;
            this.history = history;
        }

        @Override
        MaterializationAuthorityClient.Result execute(
                MetaClient client, MetaRoute route, Instant deadline, MetaCallDeadline workflow) {
            return client.materializationAuthority(route).publications(scope, history, deadline, workflow);
        }
    }
}
