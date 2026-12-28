package org.pangrova.metastore.client;

import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;

import java.time.Instant;
import java.util.Objects;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;

@Internal
public final class QualityResultAuthorityClient
        extends SourceObjectTransfer<QualityResultAuthorityClient.Intent, SourceObjectTransfer.Phase> {
    QualityResultAuthorityClient(Channel channel, MetaRoute route, String localCertificate) {
        super(channel, route, localCertificate, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_QUALITY_RESULT_PROVIDER,
                SourceAuthorityEntered.Kind.QUALITY_RESULT);
    }

    /** Immutable original for one rule of an accepted manual check. */
    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, Scope scope, long ruleId,
            ExactObjectRevision.Target target, String contentSha256, String sourceSha256, ProviderActor provider)
            implements Original {
        public Intent {
            Objects.requireNonNull(scope);
            digestBytes(acceptanceSha256);
            digestBytes(contentSha256);
            digestBytes(sourceSha256);
            if (ruleId <= 0 || target.sizeBytes() <= 0 || target.sizeBytes() > 1024 * 1024
                    || provider.certificate().equals(owner.coordinatorCertificate())) {
                throw new IllegalArgumentException("Invalid quality result original");
            }
        }
    }

    public static String eventSha256(String tenant, String executionId, long ruleId) {
        return QualityResultIntentCodec.eventSha256(tenant, executionId, ruleId);
    }

    public static String statementSha256(Intent intent) {
        return QualityResultIntentCodec.statementSha256(intent);
    }

    @Override
    SourceAuthorityMutationRequest encode(ReadRoute route, Intent intent, Phase action, Instant deadline) {
        return QualityResultIntentCodec.request(route, intent, action, deadline);
    }

    @Override
    SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent, Phase action,
            SourceAuthorityMutationReceipt receipt) {
        return QualityResultIntentCodec.checked(request, intent, action, receipt);
    }
}
