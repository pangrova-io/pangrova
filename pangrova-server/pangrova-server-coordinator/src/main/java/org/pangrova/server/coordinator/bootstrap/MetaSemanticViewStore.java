package org.pangrova.server.coordinator.bootstrap;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.metastore.client.SemanticViewAuthorityClient;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Scope;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Source;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.SemanticVersionQuery;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.semantic.api.enums.SemanticViewValidationState;
import org.pangrova.semantic.api.identity.SemanticViewId;
import org.pangrova.semantic.api.publication.SemanticViewPublication;
import org.pangrova.semantic.api.version.SemanticViewStore;
import org.pangrova.semantic.api.version.SemanticViewVersion;
import org.pangrova.semantic.api.version.SemanticViewVersionStatus;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.SemanticStatement;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** One authenticated SQL statement, one ACL observation and one monotonic operation budget. */
final class MetaSemanticViewStore implements SemanticViewStore {
    private static final int MAX_ROWS = 10_000;
    private final SemanticStatement selected;
    private final Optional<SemanticDefinitionObjects> definitions;
    private final StatementExecutionContext context;
    private final SelectedMetaScope metadata;
    private final SemanticViewAuthorityClient client;

    MetaSemanticViewStore(SemanticStatement selected, Optional<SemanticDefinitionObjects> definitions,
            StatementExecutionContext context) {
        this.selected = selected;
        this.definitions = definitions;
        this.context = context;
        var session = context.session();
        selected.requireActor(session.userIdentity(), session.tenantId());
        if (context.queryId().isBlank() || !context.queryId().equals(session.queryId())) {
            throw new AccessDeniedException("Semantic View statement differs from the selected query");
        }
        metadata = selected.access().runtime().metadataScope();
        client = metadata.semanticViewAuthority();
    }

    @Override
    public Optional<SemanticViewVersion> findVersion(SemanticViewId id, long version, Purpose purpose) {
        Scope scope = scope(id.tenantId(), id.catalogName(), id.schemaName());
        var operation = switch (purpose) {
            case CREATE -> SemanticVersionQuery.Purpose.CREATE;
            case PUBLISH -> SemanticVersionQuery.Purpose.PUBLISH;
        };
        var result = read(() -> client.version(scope, id.viewName(), version, operation,
                selected.deadline(), selected.workflow()));
        if (result instanceof SemanticViewAuthorityClient.Absent) return Optional.empty();
        var row = (SemanticViewAuthorityClient.Version) result;
        try {
            var json = definitions.orElseThrow(MetaSemanticViewStore::unavailable)
                    .read(id.tenantId(), row.definition(), row.contentSha256(),
                            selected.workflow(), selected.access()::requireLive);
            var definition = new SemanticViewVersion(id, version, row.ownerPrincipal(), json, row.contentSha256(),
                    state(row.validated()), row.diagnostic().orElse(null), row.createdAt());
            var sources = definition.requireCanonicalSources().stream().map(source ->
                    new Source(source.catalog(), source.schema(), source.table())).collect(Collectors.toSet());
            if (sources.size() != row.sources().size() || !sources.containsAll(row.sources())) {
                throw new IOException("Semantic definition does not match the admitted canonical content or sources");
            }
            selected.access().requireLive();
            return Optional.of(definition);
        } catch (IOException failure) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                    "Semantic definition could not be verified", failure);
        }
    }

    @Override
    public List<SemanticViewVersionStatus> listVersionStatuses(
            String tenantId, String catalogName, String schemaName, int limit) {
        Scope scope = scope(tenantId, catalogName, schemaName);
        // The domain probes for one extra row. Meta signals overflow explicitly without returning a partial page.
        var result = read(() -> metadata.readList(
                MetadataListRequest.semanticViewStatuses(
                        SemanticViewVersionStatus.READ_SCHEMA, scope, Math.min(limit, MAX_ROWS)),
                selected.deadline(), selected.workflow()));
        if (result instanceof SemanticViewAuthorityClient.TooMany) {
            throw new PangrovaException(PangrovaErrorCode.COORDINATOR_MEMORY_EXCEEDED,
                    "SHOW SEMANTIC VIEWS exceeds the 10000-row control-plane limit");
        }
        var rows = ((SemanticViewAuthorityClient.Statuses) result).rows().stream()
                .map(row -> new SemanticViewVersionStatus(
                        new SemanticViewId(tenantId, catalogName, schemaName, row.view()),
                        row.version(), row.ownerPrincipal(), state(row.validated()), row.createdAt(),
                        row.activeVersion(), row.publicationEpoch()))
                .toList();
        selected.access().requireLive();
        return rows;
    }

    private static SemanticViewValidationState state(boolean validated) {
        return validated ? SemanticViewValidationState.VALIDATED : SemanticViewValidationState.INVALID;
    }

    private Scope scope(String tenant, String catalog, String schema) {
        selected.requireActor(context.session().userIdentity(), tenant);
        return new Scope(tenant, selected.actor().principal(), catalog, schema, selected.revision());
    }

    private SemanticViewAuthorityClient.Value read(Supplier<SemanticViewAuthorityClient.ReadResult> request) {
        try {
            selected.access().requireLive();
            var result = request.get();
            selected.access().requireLive();
            if (result instanceof SemanticViewAuthorityClient.Observation current) return current.value();
            var reason = ((SemanticViewAuthorityClient.Unavailable) result).reason();
            if (reason == Reason.PERMISSION_DENIED) throw denied();
            throw unavailable();
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code == Status.Code.PERMISSION_DENIED || code == Status.Code.UNAUTHENTICATED) throw denied();
            throw new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                    "Semantic View read could not be confirmed", failure);
        }
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Semantic View access denied by Meta");
    }

    private static PangrovaException unavailable() {
        return new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                "Semantic View metadata authority is unavailable");
    }

    @Override
    public SemanticViewVersion createVersion(SemanticViewVersion version, boolean ifNotExists) {
        var id = version.id();
        var mutation = new MetaSemanticMutation(selected, context,
                scope(id.tenantId(), id.catalogName(), id.schemaName()));
        try {
            var receipt = mutation.create(version, ifNotExists,
                    definitions.orElseThrow(MetaSemanticViewStore::unavailable));
            var at = MetaWireCodec.decodeInstant(receipt.getCommittedAt());
            if (receipt.getExisting()) {
                return findVersion(id, version.version(), Purpose.CREATE)
                        .filter(current -> current.definitionSha256().equals(version.definitionSha256())
                                && current.createdAt().equals(at))
                        .orElseThrow(MetaSemanticViewStore::unavailable);
            }
            return new SemanticViewVersion(id, version.version(), version.ownerPrincipal(), version.definitionJson(),
                    version.definitionSha256(), version.validationState(), null, at);
        } catch (IOException failure) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                    "Semantic definition transfer could not be confirmed", failure);
        }
    }

    @Override
    public Optional<SemanticViewPublication> publishVersion(SemanticViewVersion target,
            OptionalLong expectedPublicationEpoch, String publishedBy, Instant publishedAt) {
        var id = target.id();
        var mutation = new MetaSemanticMutation(selected, context,
                scope(id.tenantId(), id.catalogName(), id.schemaName()));
        return mutation.publish(target, expectedPublicationEpoch, publishedBy);
    }
}
