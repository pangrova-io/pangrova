package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.MetadataReadSchema;

import java.time.Instant;

/** A registered exact metadata lookup with its original complete typed result. */
@Internal
public abstract sealed class MetadataGetRequest<P, E extends Exception> {
    private static final MetadataReadSchema QUALITY_RULE = new MetadataReadSchema("quality", "rule", 1);

    private final MetadataReadSchema schema;

    private MetadataGetRequest(MetadataReadSchema schema) {
        this.schema = schema;
    }

    public final MetadataReadSchema schema() {
        return schema;
    }

    abstract P execute(MetaClient client, MetaRoute route, Instant deadline, MetaCallDeadline workflow) throws E;

    /** Exact lookup of one named Quality Rule, not a listing or cursor scan. */
    public static MetadataGetRequest<QualityRuleAuthorityClient.ReadResult, RuntimeException> qualityRule(
            MetadataReadSchema schema, QualityRuleAuthorityClient.Scope scope, long catalogRevision, String name) {
        if (!QUALITY_RULE.equals(schema)) {
            throw new IllegalArgumentException("Unsupported quality rule lookup schema");
        }
        return new QualityRule(schema, scope, catalogRevision, name);
    }

    private static final class QualityRule
            extends MetadataGetRequest<QualityRuleAuthorityClient.ReadResult, RuntimeException> {
        private final QualityRuleAuthorityClient.Scope scope;
        private final long catalogRevision;
        private final String name;

        private QualityRule(MetadataReadSchema schema, QualityRuleAuthorityClient.Scope scope,
                long catalogRevision, String name) {
            super(schema);
            this.scope = scope;
            this.catalogRevision = catalogRevision;
            this.name = name;
        }

        @Override
        QualityRuleAuthorityClient.ReadResult execute(
                MetaClient client, MetaRoute route, Instant deadline, MetaCallDeadline workflow) {
            return client.qualityRuleAuthority(route).find(scope, catalogRevision, name, deadline, workflow);
        }
    }
}
