package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.MetadataWriteSchema;

import java.time.Instant;
import java.util.Objects;

/**
 * A registered business metadata command and its original deadline. Mutation
 * and confirmation keep their distinct existing result types; confirmation
 * never constructs a different command.
 */
@Internal
public abstract sealed class MetadataWriteRequest<M, R, E extends Exception> {
    private static final MetadataWriteSchema QUALITY_RULE_DEFINITION =
            new MetadataWriteSchema("quality", "rule-definition", 1);

    private final MetadataWriteSchema schema;
    private final Instant originalDeadline;

    private MetadataWriteRequest(MetadataWriteSchema schema, Instant originalDeadline) {
        this.schema = schema;
        this.originalDeadline = Objects.requireNonNull(originalDeadline, "originalDeadline");
    }

    public final MetadataWriteSchema schema() {
        return schema;
    }

    final Instant originalDeadline() {
        return originalDeadline;
    }

    abstract M execute(MetaClient client, MetaRoute route, MetaCallDeadline workflow) throws E;

    abstract R resolve(MetaClient client, MetaRoute route, Instant statusDeadline, MetaCallDeadline workflow) throws E;

    /** The original business quality rule definition command and its exact confirmation. */
    public static MetadataWriteRequest<QualityRuleAuthorityClient.MutationResult,
            QualityRuleAuthorityClient.ResolutionResult, RuntimeException> qualityRuleDefinition(
            MetadataWriteSchema schema, QualityRuleAuthorityClient.Intent intent, Instant originalDeadline) {
        if (!QUALITY_RULE_DEFINITION.equals(schema)) {
            throw new IllegalArgumentException("Unsupported quality rule definition write schema");
        }
        return new QualityRuleDefinition(schema, intent, originalDeadline);
    }

    private static final class QualityRuleDefinition
            extends MetadataWriteRequest<QualityRuleAuthorityClient.MutationResult,
            QualityRuleAuthorityClient.ResolutionResult, RuntimeException> {
        private final QualityRuleAuthorityClient.Intent intent;

        private QualityRuleDefinition(MetadataWriteSchema schema, QualityRuleAuthorityClient.Intent intent,
                Instant originalDeadline) {
            super(schema, originalDeadline);
            this.intent = Objects.requireNonNull(intent, "intent");
        }

        @Override
        QualityRuleAuthorityClient.MutationResult execute(
                MetaClient client, MetaRoute route, MetaCallDeadline workflow) {
            return client.qualityRuleAuthority(route).mutate(intent, originalDeadline(), workflow);
        }

        @Override
        QualityRuleAuthorityClient.ResolutionResult resolve(
                MetaClient client, MetaRoute route, Instant statusDeadline, MetaCallDeadline workflow) {
            return client.qualityRuleAuthority(route).resolve(intent, originalDeadline(), statusDeadline, workflow);
        }
    }
}
