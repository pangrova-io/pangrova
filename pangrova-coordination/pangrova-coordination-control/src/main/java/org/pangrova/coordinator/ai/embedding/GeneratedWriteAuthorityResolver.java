package org.pangrova.coordinator.ai.embedding;

import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.query.api.write.WriteAuthorityRequest;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.SynchronousGeneratedWrite;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Captures the original INVOKER write authority and actual SDK declaration before allocation. */
final class GeneratedWriteAuthorityResolver {
    private final CatalogRegistry catalogs;
    private final GeneratedValueMaterializationCoordinator coordinator;
    private final GeneratedWriteAuthorization authorization;

    GeneratedWriteAuthorityResolver(CatalogRegistry catalogs, GeneratedValueMaterializationCoordinator coordinator,
            GeneratedWriteAuthorization authorization) {
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
        this.coordinator = coordinator;
        this.authorization = Objects.requireNonNull(authorization, "authorization");
    }

    WriteAuthorizationReceipt resolve(WriteAuthorityRequest request) {
        QualifiedTableName table = request.table();
        ConnectorSession session = request.session();
        String tenant = session.getProperties().get("tenant_id");
        if (tenant == null || tenant.isBlank()) {
            throw new AuthorizationDeniedException("Write receipt requires the resolved authenticated tenant");
        }
        var metadata = catalogs.getCatalog(table.catalog()).getMetadata(session);
        var handle = metadata.getTableHandle(session, new SchemaTableName(table.schema(), table.table()));
        if (handle == null) {
            throw new AuthorizationDeniedException("Write declaration table is absent: " + table);
        }
        var actual = metadata.getTableMetadata(session, handle);
        var definitions = GeneratedColumnMetadataCodec.decode(actual.properties());
        var declaration = WriteDeclarationSnapshot.capture(table, actual, definitions.toByteArray(),
                definitions.getDefinitionsCount() != 0);
        if (!declaration.equals(request.compiledDeclaration())) {
            throw new AuthorizationDeniedException("Compiled write declaration changed during authority resolution");
        }
        var user = new UserIdentity(session.getUser(), Set.of(), Map.of("tenant_id", tenant), Instant.EPOCH);
        Optional<SynchronousGeneratedWrite.Qualification> qualified = Optional.empty();
        if (declaration.hasGeneratedColumns()) {
            if (coordinator == null) {
                throw new AuthorizationDeniedException(
                        "Generated-column writes require an active durable materialization owner");
            }
            qualified = coordinator.requireCompiledWriteAdmission(request, definitions, user, metadata, handle);
        }
        Set<String> sourceColumns = definitions.getDefinitionsList().stream()
                .flatMap(definition -> definition.getSourceColumnsList().stream()).collect(Collectors.toSet());
        Set<String> models = definitions.getDefinitionsList().stream()
                .map(definition -> definition.getLogicalModelName()).collect(Collectors.toSet());
        var reads = new ArrayList<>(request.readsForAuthorization());
        if (!sourceColumns.isEmpty()) {
            reads.add(coordinator.compileSource(table, sourceColumns.stream().sorted().toList(), session).permission());
        }
        var permissions = new ArrayList<>(GeneratedWriteReadPermissions.merge(reads));
        request.requiredWritePrivileges().forEach(privilege -> permissions.add(
                new DeferredAuthorizationScope.TablePermission(
                        request.table(), Set.of(), privilege, AuthorizedReadMode.NONE,
                        DeferredAuthorizationScope.PolicySnapshot.empty())));
        var qualification = qualified;
        var intent = new GeneratedWriteAuthorization.Intent(session.getUser(), tenant,
                request.internalMaterializationExecution(), declaration, permissions, models,
                request.synchronousWritePlan().map(plan -> new SynchronousGeneratedWrite(plan,
                        qualification.orElseThrow(), Optional.empty())));
        var approved = intent.scope(authorization.approve(intent));
        return DeferredAuthorizationScopeCodec.encodeWriteReceipt(approved);
    }
}
