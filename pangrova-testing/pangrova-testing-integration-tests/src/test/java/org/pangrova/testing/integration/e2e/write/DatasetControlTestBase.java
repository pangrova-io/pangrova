package org.pangrova.testing.integration.e2e.write;

import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;

import com.google.protobuf.Any;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Persisted deployments and the actor admitted by the real SQL authentication chain. */
abstract class DatasetControlTestBase extends NativeWriteLifecycleTestBase {
    protected static final String DATASET = "dataset_control";
    private String restrictedCatalog;

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        var configs = new ArrayList<>(super.connectorConfigs());
        configs.add(new ConnectorTestConfig(DATASET, SCHEMA, "lance", Map.of(
                "warehouse", tempDir.resolve("dataset-control").toString())));
        return List.copyOf(configs);
    }

    @BeforeEach
    void persistRestrictedDeployment() {
        var actor = new org.pangrova.security.api.identity.UserIdentity("quota-limited-user", Set.of(),
                Map.of("tenant_id", "quota-limited"), Instant.now());
        var selected = fileAuthorityFixture().tenantAdmission().resolveTenant(actor,
                ignored -> new org.pangrova.query.lifecycle.TenantAdmissionPort.LocalUsage(0, 0));
        selected.requireQuota();
        String tenant = selected.tenantId();
        assertThat(tenant).isNotEqualTo(authenticatedRequest().getSecurity().getTenantId());
        var descriptor = metadataBootstrap.catalogRegistry().getCatalog(DATASET).getDescriptor();
        restrictedCatalog = "dataset_restricted_" + UUID.randomUUID().toString().replace("-", "");
        metadataBootstrap.catalogRegistry().register(new CatalogDescriptor(restrictedCatalog, descriptor.type(),
                descriptor.provider(), descriptor.state(), descriptor.properties(),
                "Actual authenticated actor is not in this catalog's tenant allowlist", Set.of(tenant)));
    }

    @AfterEach
    void removeRestrictedDeployment() {
        if (restrictedCatalog != null) metadataBootstrap.catalogRegistry().unregister(restrictedCatalog);
    }

    protected final DatasetControlFixture controlFixture() throws Exception {
        return new DatasetControlFixture("http://localhost:" + coordinatorHttpServer.getPort(),
                E2E_INTERNAL_AUTH_SECRET);
    }

    protected final RuntimeCommand schemaCommand(boolean denied) {
        Type primitive = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
        Type nested = Type.newBuilder().setStruct(Type.Struct.newBuilder().addTypes(primitive)
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
        var schema = NamedStruct.newBuilder().addNames("record").addNames("id")
                .setStruct(Type.Struct.newBuilder().addTypes(nested)).build();
        var descriptor = metadataBootstrap.catalogRegistry()
                .getCatalog(denied ? restrictedCatalog : DATASET).getDescriptor();
        var request = DatasetSchemaFingerprintRequest.newBuilder()
                .setCatalog(CatalogExecutionBindingFactory.from(descriptor)).setSchema(schema)
                .addColumnTypes(LogicalType.newBuilder().setCanonicalSql("ROW(id BIGINT)").setSubstraitType(nested))
                .setSecurity(authenticatedRequest().getSecurity())
                .setDeadlineEpochMs(System.currentTimeMillis() + 60_000).build();
        return RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT)
                .setPayload(Any.pack(request)).build();
    }
}
