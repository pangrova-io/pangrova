package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.ServiceUnavailableException;
import jakarta.ws.rs.container.ContainerRequestContext;
import org.glassfish.jersey.internal.MapPropertiesDelegate;
import org.glassfish.jersey.server.ContainerRequest;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.http.endpoint.QualityMeasurementResource.Measurement;
import org.pangrova.server.coordinator.http.endpoint.QualityMeasurementResource.Target;

import java.net.URI;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QualityMeasurementResourceTest {
    private static final UUID TABLE = UUID.randomUUID();

    @Test
    void onlyPublishesOneMeasurementToTheStillAuthorizedTenant() {
        var revoke = new AtomicBoolean();
        var revoked = new AtomicBoolean();
        var route = new QualityMeasurementResource((principal, claim) ->
                QueryAccess.scoped(principal, "tenant", () -> {
                    if (revoked.get()) throw new ForbiddenException("revoked");
                }), (identity, tenant, target) -> {
                    assertThat(identity.principal()).isEqualTo("alice");
                    assertThat(tenant).isEqualTo("tenant");
                    if (!target.execution().equals("write")) return Optional.empty();
                    assertThat(target).isEqualTo(new Target("write", 11, "ice", "db", "orders", TABLE));
                    revoked.set(revoke.get());
                    return Optional.of(new Measurement(11, 13, 5, 2));
                });
        var owner = caller("tenant");
        var response = read(route, "write", owner);
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getHeaderString("Cache-Control")).isEqualTo("private, no-store");
        var body = JsonMapperFactory.shared().valueToTree(response.getEntity());
        assertThat(body.size()).isEqualTo(5);
        assertThat(body.required("rule_id").longValue()).isEqualTo(11);
        assertThat(body.required("committed_revision").longValue()).isEqualTo(13);
        assertThat(body.required("total_rows").longValue()).isEqualTo(5);
        assertThat(body.required("failed_rows").longValue()).isEqualTo(2);
        assertThat(body.required("passed").booleanValue()).isFalse();
        assertThatThrownBy(() -> read(route, "hidden", owner)).isInstanceOf(NotFoundException.class);
        assertThatThrownBy(() -> read(route, "write", null)).isInstanceOf(ForbiddenException.class);
        assertThatThrownBy(() -> read(route, "write", caller("other"))).isInstanceOf(ForbiddenException.class);
        revoke.set(true);
        assertThatThrownBy(() -> read(route, "write", owner)).isInstanceOf(ForbiddenException.class);
    }

    @Test
    void hiddenAuthorityDoesNotMaskMembershipRevocationOrBackendFailure() {
        var revoked = new AtomicBoolean();
        var route = new QualityMeasurementResource((principal, claim) ->
                QueryAccess.scoped(principal, claim, () -> {
                    if (revoked.get()) throw new ForbiddenException("revoked");
                }), (identity, tenant, target) -> {
                    if (target.execution().equals("missing")) return Optional.empty();
                    if (target.execution().equals("unavailable")) throw new ServiceUnavailableException();
                    if (target.execution().equals("revoked")) revoked.set(true);
                    throw new AuthorizationDeniedException("No schema permission");
                });
        var owner = caller("tenant");
        assertThatThrownBy(() -> read(route, "missing", owner)).isInstanceOf(NotFoundException.class);
        assertThatThrownBy(() -> read(route, "hidden", owner)).isInstanceOf(NotFoundException.class);
        assertThatThrownBy(() -> read(route, "unavailable", owner)).isInstanceOf(ServiceUnavailableException.class);
        assertThatThrownBy(() -> read(route, "revoked", owner)).isInstanceOf(ForbiddenException.class);
    }

    @Test
    void rejectsMisboundMembershipRuleOrCountsBeforePublication() {
        var owner = caller("tenant");
        var unbound = new QualityMeasurementResource((principal, claim) ->
                QueryAccess.scoped("bob", claim, () -> {}), (identity, tenant, target) -> {
                    throw new AssertionError("Must not read another principal's measurement");
                });
        assertThatThrownBy(() -> read(unbound, "write", owner)).isInstanceOf(ForbiddenException.class);
        for (var wrong : new Measurement[]{new Measurement(12, 13, 5, 2), new Measurement(11, 11, 5, 2),
                new Measurement(11, 13, 5, -1), new Measurement(11, 13, 5, 6)}) {
            var route = new QualityMeasurementResource((principal, claim) ->
                    QueryAccess.scoped(principal, claim, () -> {}),
                    (identity, tenant, target) -> Optional.of(wrong));
            assertThatThrownBy(() -> read(route, "write", owner)).isInstanceOf(IllegalStateException.class);
        }
    }

    private static jakarta.ws.rs.core.Response read(QualityMeasurementResource route,
            String execution, ContainerRequestContext caller) {
        return route.read(execution, 11, "ice", "db", "orders", TABLE.toString(), caller);
    }

    private static ContainerRequestContext caller(String tenant) {
        var request = new ContainerRequest(URI.create("https://localhost/"),
                URI.create("https://localhost/v1/query/write/quality/11"), "GET", null,
                new MapPropertiesDelegate(), null);
        request.setProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY,
                new UserIdentity("alice", Set.of(), Map.of("tenant_id", tenant), Instant.now()));
        return request;
    }
}
