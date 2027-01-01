package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.container.ContainerRequestContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository;
import org.pangrova.persistence.security.memory.tenant.InMemoryTenantStore;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.tenant.TenantResolver;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LineageResourceTest {

    private static final String NAMESPACE = "pangrova";
    private static final String TENANT = "tenant-a";
    private static final String OTHER_TENANT = "tenant-b";
    private static final String QUERY_ID = "query-1";

    private final QueryLineageFact fact = new QueryLineageFact(NAMESPACE, QUERY_ID,
            LineageEventType.COMPLETE, 1_700_000_000_000L, "SELECT 1", null,
            new QueryLineageMetadata(List.of(dataset("source"), dataset("ds")), List.of(dataset("target"))));

    private final InMemoryTenantStore memberships = new InMemoryTenantStore();
    private LineageResource resource;
    private FakeRepository repository;

    private static QueryLineageMetadata.Dataset dataset(String name) {
        return new QueryLineageMetadata.Dataset(NAMESPACE, name, List.of(), null);
    }

    @BeforeEach
    void setUp() {
        var quota = new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40);
        memberships.createTenant(new Tenant(TENANT, "Tenant A", TenantStatus.ACTIVE, quota,
                List.of(), List.of(), null, java.util.Map.of(), Instant.EPOCH, "test"));
        memberships.createTenant(new Tenant(OTHER_TENANT, "Tenant B", TenantStatus.ACTIVE, quota,
                List.of(), List.of(), null, java.util.Map.of(), Instant.EPOCH, "test"));
        memberships.addUserToTenant(TENANT, "alice", TenantRole.MEMBER);
        memberships.addUserToTenant(TENANT, "bob", TenantRole.MEMBER);
        memberships.addUserToTenant(OTHER_TENANT, "carol", TenantRole.MEMBER);
        repository = new FakeRepository(fact);
        resource = new LineageResource(repository, () -> new TenantResolver(memberships), NAMESPACE);
    }

    @Test
    void ownerReadsItsOwnLineage() {
        repository.record(QUERY_ID, "alice", TENANT);

        assertThat(resource.findByQueryId(QUERY_ID, caller("alice")).getStatus()).isEqualTo(200);
        assertThat(resource.findBySourceDataset("ds", 20, caller("alice")).getStatus()).isEqualTo(200);
        assertThat(resource.findByTargetDataset("ds", 20, caller("alice")).getStatus()).isEqualTo(200);
    }

    @Test
    void tenantResolverBindingIsResolvedPerRequestNotCapturedAtConstruction() {
        repository.record(QUERY_ID, "alice", TENANT);
        var store = new InMemoryTenantStore();
        var quota = new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40);
        store.createTenant(new Tenant(TENANT, "Tenant A", TenantStatus.ACTIVE, quota,
                List.of(), List.of(), null, java.util.Map.of(), Instant.EPOCH, "test"));
        store.addUserToTenant(TENANT, "alice", TenantRole.MEMBER);
        final TenantResolver[] installed = new TenantResolver[1];
        var lazy = new LineageResource(repository, () -> installed[0], NAMESPACE);

        assertThatThrownBy(() -> lazy.findByQueryId(QUERY_ID, caller("alice")))
                .isInstanceOf(ForbiddenException.class)
                .hasMessage("Lineage requires an active tenant-bound identity");

        installed[0] = new TenantResolver(store);
        assertThat(lazy.findByQueryId(QUERY_ID, caller("alice")).getStatus()).isEqualTo(200);
    }

    @Test
    void tenantRevokedDuringTheReadBlocksPublication() {
        repository.record(QUERY_ID, "alice", TENANT);
        repository.beforeReply = () -> memberships.removeUserFromTenant(TENANT, "alice");
        assertThatThrownBy(() -> resource.findByQueryId(QUERY_ID, caller("alice")))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void returnedFactMustMatchTheRequestedQueryAndDatasetRole() {
        repository.record(QUERY_ID, "alice", TENANT);
        assertThatThrownBy(() -> resource.findByQueryId("wrong-id", caller("alice")))
                .isInstanceOf(NotFoundException.class);
        assertThat(repository.latestScope).isEqualTo(new LineageQueryRepository.Scope(NAMESPACE, TENANT, "alice"));
        assertThat(listSize(resource.findBySourceDataset("target", 2, caller("alice")))).isZero();
        assertThat(listSize(resource.findByTargetDataset("source", 2, caller("alice")))).isZero();
        assertThat(listSize(resource.findByTargetDataset("target", 2, caller("alice")))).isOne();
    }

    @Test
    void datasetRevocationDuringReadDeniesTheEntirePage() {
        repository.record(QUERY_ID, "alice", TENANT);
        repository.beforeReply = () -> memberships.addUserToTenant(OTHER_TENANT, "alice", TenantRole.MEMBER);
        assertThatThrownBy(() -> resource.findBySourceDataset("source", 2, caller("alice")))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void suspendedTenantIsDeniedEvenForItsOwnLineage() {
        repository.record(QUERY_ID, "alice", TENANT);
        var suspended = new InMemoryTenantStore();
        var quota = new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40);
        suspended.createTenant(new Tenant(TENANT, "Tenant A", TenantStatus.SUSPENDED, quota,
                List.of(), List.of(), null, java.util.Map.of(), Instant.EPOCH, "test"));
        suspended.addUserToTenant(TENANT, "alice", TenantRole.MEMBER);
        var denied = new LineageResource(repository,
                () -> new TenantResolver(suspended), NAMESPACE);

        assertThatThrownBy(() -> denied.findByQueryId(QUERY_ID, caller("alice")))
                .isInstanceOf(ForbiddenException.class)
                .hasMessage("Lineage requires an active tenant-bound identity");
        assertThatThrownBy(() -> denied.findBySourceDataset("ds", 20, caller("alice")))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void anotherPrincipalInTheSameTenantCannotReadTheLineage() {
        repository.record(QUERY_ID, "alice", TENANT);

        assertThatThrownBy(() -> resource.findByQueryId(QUERY_ID, caller("bob")))
                .isInstanceOf(NotFoundException.class);
        assertThat(listSize(resource.findBySourceDataset("ds", 20, caller("bob")))).isZero();
        assertThat(listSize(resource.findByTargetDataset("ds", 20, caller("bob")))).isZero();
    }

    @Test
    void ownerInAnotherTenantCannotReadTheLineage() {
        // The durable record is owned by tenant A; carol now resolves to tenant B.
        repository.record(QUERY_ID, "carol", TENANT);

        assertThatThrownBy(() -> resource.findByQueryId(QUERY_ID, caller("carol")))
                .isInstanceOf(NotFoundException.class);
        assertThat(listSize(resource.findBySourceDataset("ds", 20, caller("carol")))).isZero();
    }

    @Test
    void datasetLookupsPassResolvedTenantAndPrincipalBeforeApplyingTheLimit() {
        repository.record(QUERY_ID, "alice", TENANT);
        assertThat(listSize(resource.findBySourceDataset("source", 1, caller("alice")))).isOne();
        assertThat(repository.latestLookup).isEqualTo(new Lookup("source", TENANT, "alice", 1));
        assertThat(listSize(resource.findByTargetDataset("target", 2, caller("carol")))).isZero();
        assertThat(repository.latestLookup).isEqualTo(new Lookup("target", OTHER_TENANT, "carol", 2));
    }

    @Test
    void missingLineageCarriesTheCallerSuppliedIdentifierAsPlainText() {
        repository.record(QUERY_ID, "alice", TENANT);
        var hostile = "q\"},{\"error\":\"injected";

        assertThatThrownBy(() -> resource.findByQueryId(hostile, caller("alice")))
                .isInstanceOf(NotFoundException.class)
                .hasMessage("No lineage found for query " + hostile);
    }

    @Test
    void unmappedCallerIsDenied() {
        repository.record(QUERY_ID, "mallory", TENANT);

        assertThatThrownBy(() -> resource.findByQueryId(QUERY_ID, caller("mallory")))
                .isInstanceOf(ForbiddenException.class)
                .hasMessage("Lineage requires an active tenant-bound identity");
        assertThatThrownBy(() -> resource.findBySourceDataset("ds", 20, caller("mallory")))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void everyRejectionRendersAsTheFlatCoordinatorErrorBody() {
        repository.record(QUERY_ID, "alice", TENANT);
        var mapper = new CoordinatorExceptionMapper();

        var missing = assertThrows(NotFoundException.class,
                () -> resource.findByQueryId(QUERY_ID, caller("bob")));
        assertFlat(mapper, missing, 404, PangrovaErrorCode.REST_NOT_FOUND,
                "No lineage found for query " + QUERY_ID);

        var denied = assertThrows(ForbiddenException.class,
                () -> resource.findByQueryId(QUERY_ID, caller("mallory")));
        assertFlat(mapper, denied, 403, PangrovaErrorCode.REST_ACCESS_DENIED,
                "Lineage requires an active tenant-bound identity");

        var invalid = assertThrows(IllegalArgumentException.class,
                () -> resource.findBySourceDataset(" ", 20, caller("alice")));
        assertFlat(mapper, invalid, 400, PangrovaErrorCode.REST_BAD_REQUEST, "dataset is required");
    }

    private static void assertFlat(CoordinatorExceptionMapper mapper, Exception failure,
            int status, PangrovaErrorCode code, String message) {
        try (var response = mapper.toResponse(failure)) {
            assertThat(response.getStatus()).isEqualTo(status);
            assertThat(response.getEntity()).isEqualTo(
                    new ErrorDetail(code.name(), "USER_ERROR", message));
        }
    }

    @Test
    void missingRequiredParametersAreRejectedBeforeAnyRead() {
        repository.record(QUERY_ID, "alice", TENANT);

        assertThatThrownBy(() -> resource.findByQueryId(" ", caller("alice")))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("query_id is required");
        assertThatThrownBy(() -> resource.findByQueryId(null, caller("alice")))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("query_id is required");
        assertThatThrownBy(() -> resource.findBySourceDataset(null, 20, caller("alice")))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("dataset is required");
        assertThatThrownBy(() -> resource.findByTargetDataset("", 20, caller("alice")))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("dataset is required");
    }

    private static int listSize(Response response) {
        assertThat(response.getStatus()).isEqualTo(200);
        return ((LineageResource.LineageListResponse) response.getEntity()).results().size();
    }

    private static ContainerRequestContext caller(String principal) {
        return caller(principal, java.util.Map.of());
    }

    private static ContainerRequestContext caller(String principal, java.util.Map<String, String> claims) {
        var request = new org.glassfish.jersey.server.ContainerRequest(URI.create("https://localhost/"),
                URI.create("https://localhost/v1/lineage/query"), "GET", null,
                new org.glassfish.jersey.internal.MapPropertiesDelegate(), null);
        request.setProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY,
                new org.pangrova.security.api.identity.UserIdentity(principal, java.util.Set.of(), claims, Instant.now()));
        return request;
    }

    @Test
    void terminalQueryRequiresTheAuthenticatedTenantAndRechecksBeforePublishing() {
        repository.record(QUERY_ID, "alice", TENANT);
        var revoked = new java.util.concurrent.atomic.AtomicBoolean();
        var selected = LineageResource.terminalHistory((principal, claim) ->
                org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess.scoped(principal, TENANT, () -> {
                    if (revoked.get()) throw new ForbiddenException("revoked");
                }), (id, access) -> {
                    repository.beforeReply.run();
                    return Optional.of(repository.row);
                }, (scope, access, dataset, limit, source) -> source
                        ? repository.findBySourceDataset(scope, dataset, limit)
                        : repository.findByTargetDataset(scope, dataset, limit), NAMESPACE);
        var exact = selected.findByQueryId(QUERY_ID, caller("alice"));
        assertThat(exact.getStatus()).isEqualTo(200);
        assertThat(exact.getHeaderString("Cache-Control")).isEqualTo("private, no-store");
        assertThat(((LineageResource.LineageResponse) exact.getEntity()).sql()).isNull();
        for (var page : List.of(selected.findBySourceDataset("ds", 1, caller("alice")),
                selected.findByTargetDataset("target", 1, caller("alice")))) {
            assertThat(page.getHeaderString("Cache-Control")).isEqualTo("private, no-store");
            assertThat(((LineageResource.LineageListResponse) page.getEntity()).results())
                    .singleElement().satisfies(row -> assertThat(row.sql()).isNull());
        }
        assertThatThrownBy(() -> selected.findByQueryId(QUERY_ID, caller("alice", java.util.Map.of("tenant_id", OTHER_TENANT))))
                .isInstanceOf(ForbiddenException.class);
        assertThatThrownBy(() -> selected.findByQueryId(QUERY_ID, caller("bob"))).isInstanceOf(NotFoundException.class);
        assertThatThrownBy(() -> selected.findByQueryId(QUERY_ID, null)).isInstanceOf(ForbiddenException.class);
        assertThat(listSize(selected.findBySourceDataset("ds", 1, caller("alice")))).isOne();
        assertThat(listSize(selected.findByTargetDataset("target", 100, caller("alice")))).isOne();
        assertThat(listSize(selected.findByTargetDataset("ds", 1, caller("alice")))).isZero();
        assertThat(listSize(selected.findBySourceDataset("ds", 1, caller("bob")))).isZero();
        assertThatThrownBy(() -> selected.findByTargetDataset("target", 101, caller("alice")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> selected.findBySourceDataset("ds", 0, caller("alice")))
                .isInstanceOf(IllegalArgumentException.class);
        repository.beforeReply = () -> revoked.set(true);
        assertThatThrownBy(() -> selected.findBySourceDataset("ds", 1, caller("alice")))
                .isInstanceOf(ForbiddenException.class);
        revoked.set(false);
        assertThatThrownBy(() -> selected.findByQueryId(QUERY_ID, caller("alice")))
                .isInstanceOf(ForbiddenException.class);
    }

    private record Lookup(String dataset, String tenantId, String principal, int limit) {}

    private static final class FakeRepository implements LineageQueryRepository {
        private final QueryLineageFact fact;
        private Lookup latestLookup;
        private Scope latestScope;
        private OwnedFact row;
        private Runnable beforeReply = () -> {};

        FakeRepository(QueryLineageFact fact) {
            this.fact = fact;
        }

        void record(String queryId, String principal, String tenantId) {
            assertThat(queryId).isEqualTo(fact.queryId());
            row = new OwnedFact(new Scope(NAMESPACE, tenantId, principal), fact);
        }

        @Override
        public Optional<OwnedFact> findByQueryId(Scope caller, String queryId) {
            latestScope = caller;
            beforeReply.run();
            // Deliberately return the recorded owner even for another caller.
            return Optional.ofNullable(row);
        }

        @Override
        public List<OwnedFact> findBySourceDataset(Scope caller, String datasetName, int limit) {
            latestLookup = new Lookup(datasetName, caller.tenantId(), caller.principal(), limit);
            beforeReply.run();
            return List.of(row);
        }

        @Override
        public List<OwnedFact> findByTargetDataset(Scope caller, String datasetName, int limit) {
            latestLookup = new Lookup(datasetName, caller.tenantId(), caller.principal(), limit);
            beforeReply.run();
            return List.of(row);
        }
    }
}
