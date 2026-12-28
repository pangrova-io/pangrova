package org.pangrova.metastore.client;

import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Scope;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Source;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;

@Internal
public final class SemanticDefinitionAuthorityClient
        extends SourceObjectTransfer<SemanticDefinitionAuthorityClient.Intent, SourceObjectTransfer.Action> {
    SemanticDefinitionAuthorityClient(Channel channel, MetaRoute route, String localCertificate) {
        super(channel, route, localCertificate, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_SEMANTIC_DEFINITION_PROVIDER,
                SourceAuthorityEntered.Kind.SEMANTIC);
    }

    public sealed interface Operation permits Create, Publish {}

    public record Create(ExactObjectRevision.Target target, boolean ifNotExists, ProviderActor actor)
            implements Operation {
        public Create {
            Objects.requireNonNull(actor);
            if (target.sizeBytes() <= 0 || target.sizeBytes() > 1024 * 1024) {
                throw new IllegalArgumentException("Invalid Semantic View definition size");
            }
        }
    }

    public record Publish(OptionalLong expectedEpoch) implements Operation {
        public Publish {
            if (expectedEpoch.isPresent()
                    && (expectedEpoch.getAsLong() <= 0 || expectedEpoch.getAsLong() == Long.MAX_VALUE)) {
                throw new IllegalArgumentException("Invalid Semantic View publication epoch");
            }
        }
    }

    public record Intent(String queryId, SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256,
            Scope scope, String view, long version, String definitionSha256, List<Source> sources,
            Operation operation) implements Original {
        public Intent {
            Objects.requireNonNull(scope);
            Objects.requireNonNull(operation);
            SemanticViewAuthorityClient.identifier(view);
            digestBytes(definitionSha256);
            digestBytes(acceptanceSha256);
            sources = List.copyOf(sources);
            if (!owner.anchor().executionId().equals(queryId) || version <= 0
                    || operation instanceof Create create && (sources.isEmpty()
                    || create.actor().certificate().equals(owner.coordinatorCertificate()))
                    || operation instanceof Publish && !sources.isEmpty()) {
                throw new IllegalArgumentException("Invalid Semantic View original intent");
            }
            for (int i = 1; i < sources.size(); i++) {
                if (SemanticViewAuthorityClient.DEPENDENCIES.compare(sources.get(i - 1), sources.get(i)) >= 0) {
                    throw new IllegalArgumentException("Unordered Semantic View dependencies");
                }
            }
        }

        @Override
        public ProviderActor provider() {
            if (operation instanceof Create create) return create.actor();
            throw new IllegalArgumentException("Publication has no object transfer");
        }
    }

    public record PublishVersion() implements Action {
        @Override public int tag() { return 6; }
    }

    public static String statementSha256(Intent intent) {
        return SemanticDefinitionIntentCodec.statementSha256(intent);
    }

    @Override
    SourceAuthorityMutationRequest encode(ReadRoute route, Intent intent, Action action, Instant deadline) {
        return SemanticDefinitionIntentCodec.request(route, intent, action, deadline);
    }

    @Override
    SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent, Action action,
            SourceAuthorityMutationReceipt receipt) {
        return SemanticDefinitionIntentCodec.checked(request, intent, action, receipt);
    }
}
