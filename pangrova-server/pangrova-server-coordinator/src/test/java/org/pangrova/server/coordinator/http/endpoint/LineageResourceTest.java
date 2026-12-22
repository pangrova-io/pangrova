package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository;
import org.pangrova.persistence.security.memory.tenant.InMemoryTenantStore;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.query.api.audit.QueryAuditStore;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.tenant.TenantResolver;

import java.security.Principal;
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
            LineageEventType.COMPLETE, 1_700_000_000_000L, "SELECT 1", null, QueryLineageMetadata.empty());
    private final FakeAuditStore audits = new FakeAuditStore();
    private LineageResource resource;
    private FakeRepository repository;

    @BeforeEach
    void setUp() {
        var store = new InMemoryTenantStore();
        var quota = new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40);
        store.createTenant(new Tenant(TENANT, "Tenant A", TenantStatus.ACTIVE, quota,
                List.of(), List.of(), null, java.util.Map.of(), Instant.EPOCH, "test"));
        store.createTenant(new Tenant(OTHER_TENANT, "Tenant B", TenantStatus.ACTIVE, quota,
                List.of(), List.of(), null, java.util.Map.of(), Instant.EPOCH, "test"));
        store.addUserToTenant(TENANT, "alice", TenantRole.MEMBER);
        store.addUserToTenant(TENANT, "bob", TenantRole.MEMBER);
        store.addUserToTenant(OTHER_TENANT, "carol", TenantRole.MEMBER);
        repository = new FakeRepository(fact);
        resource = new LineageResource(repository, audits, () -> new TenantResolver(store), NAMESPACE);
    }

    @Test
    void ownerReadsItsOwnLineage() {
        audits.record(QUERY_ID, "alice", TENANT);

        assertThat(resource.findByQueryId(QUERY_ID, caller("alice")).getStatus()).isEqualTo(200);
        assertThat(resource.findBySourceDataset("ds", 20, caller("alice")).getStatus()).isEqualTo(200);
        assertThat(resource.findByTargetDataset("ds", 20, caller("alice")).getStatus()).isEqualTo(200);
    }

    @Test
    void tenantResolverBindingIsResolvedPerRequestNotCapturedAtConstruction() {
        audits.record(QUERY_ID, "alice", TENANT);
        var store = new InMemoryTenantStore();
        var quota = new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40);
        store.createTenant(new Tenant(TENANT, "Tenant A", TenantStatus.ACTIVE, quota,
                List.of(), List.of(), null, java.util.Map.of(), Instant.EPOCH, "test"));
        store.addUserToTenant(TENANT, "alice", TenantRole.MEMBER);
        final TenantResolver[] installed = new TenantResolver[1];
        var lazy = new LineageResource(new FakeRepository(fact), audits, () -> installed[0], NAMESPACE);

        assertThatThrownBy(() -> lazy.findByQueryId(QUERY_ID, caller("alice")))
                .isInstanceOf(ForbiddenException.class)
                .hasMessage("Lineage requires an active tenant-bound identity");

        installed[0] = new TenantResolver(store);
        assertThat(lazy.findByQueryId(QUERY_ID, caller("alice")).getStatus()).isEqualTo(200);
    }

    @Test
    void suspendedTenantIsDeniedEvenForItsOwnLineage() {
        audits.record(QUERY_ID, "alice", TENANT);
        var suspended = new InMemoryTenantStore();
        var quota = new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40);
        suspended.createTenant(new Tenant(TENANT, "Tenant A", TenantStatus.SUSPENDED, quota,
                List.of(), List.of(), null, java.util.Map.of(), Instant.EPOCH, "test"));
        suspended.addUserToTenant(TENANT, "alice", TenantRole.MEMBER);
        var denied = new LineageResource(new FakeRepository(fact), audits,
                () -> new TenantResolver(suspended), NAMESPACE);

        assertThatThrownBy(() -> denied.findByQueryId(QUERY_ID, caller("alice")))
                .isInstanceOf(ForbiddenException.class)
                .hasMessage("Lineage requires an active tenant-bound identity");
        assertThatThrownBy(() -> denied.findBySourceDataset("ds", 20, caller("alice")))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void anotherPrincipalInTheSameTenantCannotReadTheLineage() {
        audits.record(QUERY_ID, "alice", TENANT);

        assertThatThrownBy(() -> resource.findByQueryId(QUERY_ID, caller("bob")))
                .isInstanceOf(NotFoundException.class);
        assertThat(listSize(resource.findBySourceDataset("ds", 20, caller("bob")))).isZero();
        assertThat(listSize(resource.findByTargetDataset("ds", 20, caller("bob")))).isZero();
    }

    @Test
    void ownerInAnotherTenantCannotReadTheLineage() {
        // The durable record is owned by tenant A; carol now resolves to tenant B.
        audits.record(QUERY_ID, "carol", TENANT);

        assertThatThrownBy(() -> resource.findByQueryId(QUERY_ID, caller("carol")))
                .isInstanceOf(NotFoundException.class);
        assertThat(listSize(resource.findBySourceDataset("ds", 20, caller("carol")))).isZero();
    }

    @Test
    void datasetLookupsPassResolvedTenantAndPrincipalBeforeApplyingTheLimit() {
        audits.record(QUERY_ID, "alice", TENANT);
        assertThat(listSize(resource.findBySourceDataset("source", 1, caller("alice")))).isOne();
        assertThat(repository.latestLookup).isEqualTo(new Lookup("source", TENANT, "alice", 1));
        assertThat(listSize(resource.findByTargetDataset("target", 2, caller("carol")))).isZero();
        assertThat(repository.latestLookup).isEqualTo(new Lookup("target", OTHER_TENANT, "carol", 2));
    }

    @Test
    void missingLineageCarriesTheCallerSuppliedIdentifierAsPlainText() {
        audits.record(QUERY_ID, "alice", TENANT);
        var hostile = "q\"},{\"error\":\"injected";

        assertThatThrownBy(() -> resource.findByQueryId(hostile, caller("alice")))
                .isInstanceOf(NotFoundException.class)
                .hasMessage("No lineage found for query " + hostile);
    }

    @Test
    void unmappedCallerIsDenied() {
        audits.record(QUERY_ID, "mallory", TENANT);

        assertThatThrownBy(() -> resource.findByQueryId(QUERY_ID, caller("mallory")))
                .isInstanceOf(ForbiddenException.class)
                .hasMessage("Lineage requires an active tenant-bound identity");
        assertThatThrownBy(() -> resource.findBySourceDataset("ds", 20, caller("mallory")))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void everyRejectionRendersAsTheFlatCoordinatorErrorBody() {
        audits.record(QUERY_ID, "alice", TENANT);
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
        audits.record(QUERY_ID, "alice", TENANT);

        assertThatThrownBy(() -> resource.findByQueryId(" ", caller("alice")))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("query_id is required");
        assertThatThrownBy(() -> resource.findByQueryId(null, caller("alice")))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("query_id is required");
        assertThatThrownBy(() -> resource.findBySourceDataset(null, 20, caller("alice")))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("dataset is required");
        assertThatThrownBy(() -> resource.findByTargetDataset("", 20, caller("alice")))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("dataset is required");
    }

    @SuppressWarnings("unchecked")
    private static int listSize(Response response) {
        assertThat(response.getStatus()).isEqualTo(200);
        return ((LineageResource.LineageListResponse) response.getEntity()).results().size();
    }

    private static SecurityContext caller(String principal) {
        return new SecurityContext() {
            @Override
            public Principal getUserPrincipal() {
                return () -> principal;
            }

            @Override
            public boolean isUserInRole(String role) {
                return false;
            }

            @Override
            public boolean isSecure() {
                return true;
            }

            @Override
            public String getAuthenticationScheme() {
                return "BEARER";
            }
        };
    }

    private record Lookup(String dataset, String tenantId, String principal, int limit) {}

    private static final class FakeRepository implements LineageQueryRepository {
        private final QueryLineageFact fact;
        private Lookup latestLookup;

        FakeRepository(QueryLineageFact fact) {
            this.fact = fact;
        }

        @Override
        public Optional<QueryLineageFact> findByQueryId(String namespace, String queryId) {
            return fact.queryId().equals(queryId) ? Optional.of(fact) : Optional.empty();
        }

        @Override
        public List<QueryLineageFact> findBySourceDataset(String namespace, String datasetName,
                String tenantId, String principal, int limit) {
            latestLookup = new Lookup(datasetName, tenantId, principal, limit);
            return List.of(fact);
        }

        @Override
        public List<QueryLineageFact> findByTargetDataset(String namespace, String datasetName,
                String tenantId, String principal, int limit) {
            latestLookup = new Lookup(datasetName, tenantId, principal, limit);
            return List.of(fact);
        }
    }

    private static final class FakeAuditStore implements QueryAuditStore {
        private final java.util.Map<String, QueryAuditRecord> records = new java.util.HashMap<>();

        void record(String queryId, String principal, String tenantId) {
            records.put(principal + '\0' + queryId, QueryAuditRecord.terminal(queryId, principal,
                    "SELECT 1", tenantId, 0, null, 0, Instant.EPOCH, true));
        }

        @Override
        public void save(QueryAuditRecord record) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<QueryAuditRecord> findById(String queryId, String principal) {
            return Optional.ofNullable(records.get(principal + '\0' + queryId));
        }

        @Override
        public long deleteOlderThan(int retentionDays) {
            return 0;
        }
    }
}
