package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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

class LineageResourceTest {

    private static final String NAMESPACE = "pangrova";
    private static final String TENANT = "tenant-a";
    private static final String OTHER_TENANT = "tenant-b";
    private static final String QUERY_ID = "query-1";

    private final QueryLineageFact fact = new QueryLineageFact(NAMESPACE, QUERY_ID,
            LineageEventType.COMPLETE, 1_700_000_000_000L, "SELECT 1", null, QueryLineageMetadata.empty());
    private final FakeAuditStore audits = new FakeAuditStore();
    private LineageResource resource;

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
        var repository = new FakeRepository(fact);
        resource = new LineageResource(repository, audits, new TenantResolver(store), NAMESPACE);
    }

    @Test
    void ownerReadsItsOwnLineage() {
        audits.record(QUERY_ID, "alice", TENANT);

        assertThat(resource.findByQueryId(QUERY_ID, caller("alice")).getStatus()).isEqualTo(200);
        assertThat(resource.findBySourceDataset("ds", 20, caller("alice")).getStatus()).isEqualTo(200);
        assertThat(resource.findByTargetDataset("ds", 20, caller("alice")).getStatus()).isEqualTo(200);
    }

    @Test
    void anotherPrincipalInTheSameTenantCannotReadTheLineage() {
        audits.record(QUERY_ID, "alice", TENANT);

        assertThat(resource.findByQueryId(QUERY_ID, caller("bob")).getStatus()).isEqualTo(404);
        assertThat(listSize(resource.findBySourceDataset("ds", 20, caller("bob")))).isZero();
        assertThat(listSize(resource.findByTargetDataset("ds", 20, caller("bob")))).isZero();
    }

    @Test
    void ownerInAnotherTenantCannotReadTheLineage() {
        // The durable record is owned by tenant A; carol now resolves to tenant B.
        audits.record(QUERY_ID, "carol", TENANT);

        assertThat(resource.findByQueryId(QUERY_ID, caller("carol")).getStatus()).isEqualTo(404);
        assertThat(listSize(resource.findBySourceDataset("ds", 20, caller("carol")))).isZero();
    }

    @Test
    void missingLineageErrorBodyCannotBeBrokenByTheCallerSuppliedIdentifier() throws Exception {
        audits.record(QUERY_ID, "alice", TENANT);
        var hostile = "q\"},{\"error\":\"injected";

        var response = resource.findByQueryId(hostile, caller("alice"));

        assertThat(response.getStatus()).isEqualTo(404);
        var body = new com.fasterxml.jackson.databind.ObjectMapper()
                .readTree(String.valueOf(response.getEntity()));
        assertThat(body.size()).isEqualTo(1);
        assertThat(body.get("error").asText()).isEqualTo("No lineage found for query " + hostile);
    }

    @Test
    void unmappedCallerIsDenied() {
        audits.record(QUERY_ID, "mallory", TENANT);

        assertThat(resource.findByQueryId(QUERY_ID, caller("mallory")).getStatus()).isEqualTo(403);
        assertThat(resource.findBySourceDataset("ds", 20, caller("mallory")).getStatus()).isEqualTo(403);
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

    private static final class FakeRepository implements LineageQueryRepository {
        private final QueryLineageFact fact;

        FakeRepository(QueryLineageFact fact) {
            this.fact = fact;
        }

        @Override
        public Optional<QueryLineageFact> findByQueryId(String namespace, String queryId) {
            return fact.queryId().equals(queryId) ? Optional.of(fact) : Optional.empty();
        }

        @Override
        public List<QueryLineageFact> findBySourceDataset(String namespace, String datasetName, int limit) {
            return List.of(fact);
        }

        @Override
        public List<QueryLineageFact> findByTargetDataset(String namespace, String datasetName, int limit) {
            return List.of(fact);
        }
    }

    private static final class FakeAuditStore implements QueryAuditStore {
        private final java.util.Map<String, QueryAuditRecord> records = new java.util.HashMap<>();

        void record(String queryId, String principal, String tenantId) {
            records.put(principal + '\0' + queryId, QueryAuditRecord.wallTimeOnly(
                    queryId, principal, "SELECT 1", tenantId, 0, Instant.EPOCH, true));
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
