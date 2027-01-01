package org.pangrova.server.coordinator.bootstrap;

import jakarta.ws.rs.ServiceUnavailableException;
import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager.Caller;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.CdcWatermarkState;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.watermark.CdcWatermarkManager.Enrollment;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaCdcWatermarksTest {
    private static final Instant NOW = Instant.parse("2026-12-31T00:00:00Z");
    private static final UUID REQUEST = UUID.fromString("11112222-3333-4444-5555-666677778888");
    @Test
    void enrollsTheCurrentStreamWithItsExactMaintenanceTermAndGeneratorPolicyIdentity() {
        var definition = definition(false);
        var authority = new FakeAuthority(definition);
        var manager = new MetaCdcWatermarks(() -> authority, () -> OptionalLong.of(42));
        var result = manager.enroll(caller("tenant", "tenant"), "events", Duration.ofSeconds(5, 123));
        assertThat(result).isEqualTo(authority.result(authority.policy));
        assertThat(authority.enrollCalled).isTrue();
        assertThat(authority.term).isEqualTo(42);
        assertThat(authority.policy.policyId()).isEqualTo(REQUEST);
        assertThat(authority.policy.allowedLateness()).isEqualTo(Duration.ofSeconds(5, 123));
        assertThat(authority.policy.inventory()).isEqualTo(
                MetaStreamCheckpoints.inventory(definition.enrollment().orElseThrow()));
        assertThat(authority.currentChecks.get()).isGreaterThan(0);
    }

    @Test
    void foreignTenantOrForgedMembershipCannotReadOrEnroll() {
        var authority = new FakeAuthority(definition(false));
        authority.session = new MetaCdcWatermarks.Authority.Session("other", "alice", 7, () -> {});
        var manager = new MetaCdcWatermarks(() -> authority, () -> OptionalLong.of(42));
        assertThatThrownBy(() -> manager.enroll(caller("tenant", "tenant"), "events", Duration.ofSeconds(5)))
                .isInstanceOf(AuthorizationDeniedException.class);
        var requested = new Caller("alice", "tenant", "other", REQUEST);
        authority.session = new MetaCdcWatermarks.Authority.Session("tenant", "alice", 7, () -> {});
        assertThatThrownBy(() -> manager.enroll(requested, "events", Duration.ofSeconds(5)))
                .isInstanceOf(AuthorizationDeniedException.class);
        var forged = new FakeAuthority(definition(false));
        forged.session = new MetaCdcWatermarks.Authority.Session("tenant", "bob", 7, () -> {});
        assertThatThrownBy(() -> new MetaCdcWatermarks(() -> forged, () -> OptionalLong.of(42))
                .enroll(caller("tenant", "tenant"), "events", Duration.ofSeconds(5)))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThat(authority.enrollCalled).isFalse();
        assertThat(forged.enrollCalled).isFalse();
    }

    @Test
    void revokedCurrentMembershipCannotEnroll() {
        var authority = new FakeAuthority(definition(false));
        authority.session = new MetaCdcWatermarks.Authority.Session("tenant", "alice", 7, () -> {
            throw new AccessDeniedException("revoked");
        });
        var manager = new MetaCdcWatermarks(() -> authority, () -> OptionalLong.of(42));
        assertThatThrownBy(() -> manager.enroll(caller("tenant", "tenant"), "events", Duration.ofSeconds(5)))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(authority.enrollCalled).isFalse();
    }

    @Test
    void staleSuspendedOrReplacedStreamRevisionIsRefusedBeforeEnrollment() {
        var suspended = new FakeAuthority(definition(true));
        assertThatThrownBy(() -> new MetaCdcWatermarks(() -> suspended, () -> OptionalLong.of(42))
                .enroll(caller("tenant", "tenant"), "events", Duration.ofSeconds(5)))
                .isInstanceOf(StaleEpochException.class);
        assertThat(suspended.enrollCalled).isFalse();

        var replaced = new FakeAuthority(definition(false));
        replaced.state = replaced.state.toBuilder().epoch(replaced.state.epoch() + 1).build();
        replaced.observed = new MetaCdcWatermarks.Authority.Observed(replaced.observed.definition(), replaced.state);
        assertThatThrownBy(() -> new MetaCdcWatermarks(() -> replaced, () -> OptionalLong.of(42))
                .enroll(caller("tenant", "tenant"), "events", Duration.ofSeconds(5)))
                .isInstanceOf(StaleEpochException.class);
        assertThat(replaced.enrollCalled).isFalse();
    }

    @Test
    void unconfirmedMetaResultIsReportedUnavailableWithoutResending() {
        var authority = new FakeAuthority(definition(false));
        authority.enrollFailure = new IllegalStateException("Unconfirmed stream enrollment Unknown");
        var manager = new MetaCdcWatermarks(() -> authority, () -> OptionalLong.of(42));
        assertThatThrownBy(() -> manager.enroll(caller("tenant", "tenant"), "events", Duration.ofSeconds(5)))
                .isInstanceOf(ServiceUnavailableException.class)
                .hasMessageContaining(REQUEST.toString());
        assertThat(authority.enrollCalled).isTrue();
        assertThat(authority.enrollCalls.get()).isEqualTo(1);
    }

    @Test
    void missingMaintenanceOwnerOrSourceEnrollmentRefusesWithoutMutation() {
        var authority = new FakeAuthority(definition(false));
        var manager = new MetaCdcWatermarks(() -> authority, OptionalLong::empty);
        assertThatThrownBy(() -> manager.enroll(caller("tenant", "tenant"), "events", Duration.ofSeconds(5)))
                .isInstanceOf(ServiceUnavailableException.class);
        assertThat(authority.enrollCalled).isFalse();

        var unenrolledDefinition = new Definition(authority.observed.definition().name(),
                authority.observed.definition().checkpoint(), authority.observed.definition().epoch(), false,
                authority.observed.definition().table(), authority.observed.definition().original(),
                authority.observed.definition().digest(), authority.observed.definition().created(),
                authority.observed.definition().updated(), Optional.empty(), Optional.empty());
        var unenrolled = new FakeAuthority(unenrolledDefinition);
        assertThatThrownBy(() -> new MetaCdcWatermarks(() -> unenrolled, () -> OptionalLong.of(42))
                .enroll(caller("tenant", "tenant"), "events", Duration.ofSeconds(5)))
                .isInstanceOf(jakarta.ws.rs.WebApplicationException.class)
                .extracting(failure -> ((jakarta.ws.rs.WebApplicationException) failure).getResponse().getStatus())
                .isEqualTo(409);
        assertThat(unenrolled.enrollCalled).isFalse();
    }

    private static Definition definition(boolean suspended) {
        var base = MetaCdcHistoryTest.definition(MetaCdcHistoryTest.receipts(2, 2));
        return new Definition(base.name(), base.checkpoint(), base.epoch(), suspended, base.table(), base.original(),
                base.digest(), base.created(), base.updated(), base.enrollment(), base.progress());
    }

    private static Caller caller(String claim, String requested) {
        return new Caller("alice", claim, requested, REQUEST);
    }

    private static StreamState state(Definition definition) {
        return StreamState.builder().streamName(definition.name()).tenantId("tenant")
                .checkpointId("stream:" + definition.checkpoint()).lifecycleState(StreamLifecycleState.RUNNING)
                .targetTable("lake.sales.orders").sourceProvider("kafka").sourceFormat("debezium-json")
                .sourceProperties(Map.of()).streamProperties(Map.of()).creatorIdentity("alice")
                .epoch(definition.epoch()).createdAt(NOW).updatedAt(NOW).build();
    }

    private static final class FakeAuthority implements MetaCdcWatermarks.Authority {
        private Definition observedDefinition;
        private StreamState state;
        private Session session = new Session("tenant", "alice", 7, () -> {});
        private RuntimeException enrollFailure;
        private boolean enrollCalled;
        private long term;
        private org.pangrova.common.cdc.CdcWatermarkPolicy policy;
        private final AtomicInteger currentChecks = new AtomicInteger();
        private final AtomicInteger enrollCalls = new AtomicInteger();
        private Observed observed;

        FakeAuthority(Definition definition) {
            this.observedDefinition = definition;
            this.state = state(definition);
            this.observed = new Observed(definition, state);
            this.session = new Session("tenant", "alice", 7, currentChecks::incrementAndGet);
        }

        @Override
        public Session authorize(Caller caller, Instant deadline, MetaCallDeadline workflow) {
            return session;
        }

        @Override
        public Observed read(Session session, String stream, Instant deadline, MetaCallDeadline workflow)
                throws IOException {
            return observed;
        }

        @Override
        public Enrollment enroll(Session session, Observed observed, org.pangrova.common.cdc.CdcWatermarkPolicy policy,
                long term, Runnable requireCurrent, Instant deadline, MetaCallDeadline workflow) {
            enrollCalled = true;
            enrollCalls.incrementAndGet();
            this.term = term;
            this.policy = policy;
            requireCurrent.run();
            if (enrollFailure != null) throw enrollFailure;
            return result(policy);
        }

        Enrollment result(org.pangrova.common.cdc.CdcWatermarkPolicy policy) {
            var definition = observed.definition();
            return new Enrollment(definition.name(), "stream:" + definition.checkpoint(), definition.epoch(),
                    policy.policyId(), policy.allowedLateness().getSeconds(), policy.allowedLateness().getNano(),
                    CdcWatermarkState.INITIALIZING, null);
        }
    }
}
