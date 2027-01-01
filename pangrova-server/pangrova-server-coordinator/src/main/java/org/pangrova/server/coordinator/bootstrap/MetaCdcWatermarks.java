package org.pangrova.server.coordinator.bootstrap;

import jakarta.ws.rs.ServiceUnavailableException;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.common.exception.StreamNotFoundException;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.StreamDefinitionClient;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.watermark.CdcWatermarkManager;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

/** Binds one authenticated watermark policy enrollment to the current stream incarnation and maintenance term. */
final class MetaCdcWatermarks implements CdcWatermarkManager {
    private static final Duration BUDGET = Duration.ofSeconds(5);

    /** Meta boundary used by the production adapter and focused refusal tests. */
    interface Authority {
        record Session(String tenant, String principal, long revision, Runnable requireCurrent) {}

        record Observed(Definition definition, StreamState state) {}

        Session authorize(CdcLifecycleManager.Caller caller, Instant deadline, MetaCallDeadline workflow);

        Observed read(Session session, String stream, Instant deadline, MetaCallDeadline workflow) throws IOException;

        CdcWatermarkManager.Enrollment enroll(Session session, Observed observed, CdcWatermarkPolicy policy, long term,
                Runnable requireCurrent, Instant deadline, MetaCallDeadline workflow);
    }

    private final Supplier<Authority> authority;
    private final Supplier<OptionalLong> term;

    MetaCdcWatermarks(Supplier<Authority> authority, Supplier<OptionalLong> term) {
        this.authority = Objects.requireNonNull(authority, "authority");
        this.term = Objects.requireNonNull(term, "term");
    }

    MetaCdcWatermarks(Supplier<CoordinatorMetaRuntime> runtime, Supplier<OptionalLong> term,
            Supplier<MetaSourceObjects> objects) {
        this(() -> new MetaAuthority(runtime, objects), term);
    }

    @Override
    public CdcWatermarkManager.Enrollment enroll(CdcLifecycleManager.Caller caller, String streamName, Duration allowedLateness) {
        if (caller == null || caller.principal() == null || caller.principal().isBlank()
                || caller.requestId() == null || caller.requestId().equals(new java.util.UUID(0, 0))) {
            throw new AuthorizationDeniedException("Authenticated CDC watermark caller is required");
        }
        if (caller.principal().chars().anyMatch(Character::isISOControl)
                || caller.principal().getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 1024) {
            throw new AuthorizationDeniedException("Invalid CDC watermark caller identity");
        }
        if (streamName == null || streamName.isBlank() || streamName.equals("*")
                || streamName.chars().anyMatch(Character::isISOControl)
                || streamName.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 255) {
            throw new IllegalArgumentException("Invalid CDC stream name");
        }
        if (allowedLateness == null || allowedLateness.isNegative()
                || allowedLateness.getSeconds() < 0 || allowedLateness.getNano() < 0
                || allowedLateness.getNano() >= 1_000_000_000) {
            throw new IllegalArgumentException("Invalid CDC watermark allowed lateness");
        }
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var selected = authority.get();
        if (selected == null) throw unavailable("CDC watermark enrollment authority is unavailable");
        var session = selected.authorize(caller, deadline, workflow);
        if (session == null) throw unavailable("CDC watermark enrollment authority is unavailable");
        if (caller.tenantClaim() != null && !caller.tenantClaim().equals(session.tenant())
                || caller.requestedTenant() != null && !caller.requestedTenant().equals(session.tenant())
                || !caller.principal().equals(session.principal())) {
            throw new AuthorizationDeniedException("Current CDC stream tenant membership is required");
        }
        var observed = read(selected, session, streamName, deadline, workflow);
        var definition = observed.definition();
        var state = observed.state();
        if (!session.tenant().equals(state.tenantId()) || !session.principal().equals(state.creatorIdentity())) {
            throw new AuthorizationDeniedException("Current CDC stream ownership is required");
        }
        if (!definition.name().equals(streamName) || state.epoch() != definition.epoch()
                || !state.checkpointId().equals("stream:" + definition.checkpoint())) {
            throw new StaleEpochException(streamName, definition.epoch());
        }
        if (definition.suspended()) throw new StaleEpochException(streamName, definition.epoch());
        if (definition.enrollment().isEmpty()) {
            throw new WebApplicationException("CDC stream source must be enrolled before a watermark policy",
                    Response.status(Response.Status.CONFLICT).build());
        }
        var inventory = MetaStreamCheckpoints.inventory(definition.enrollment().orElseThrow());
        var policy = new CdcWatermarkPolicy(caller.requestId(), allowedLateness, inventory);
        long held = term.get().orElseThrow(() ->
                unavailable("CDC watermark enrollment requires the current maintenance owner"));
        Runnable requireCurrent = () -> {
            session.requireCurrent().run();
            workflow.requireLive();
            if (term.get().orElse(-1L) != held) {
                throw new IllegalStateException("CDC watermark maintenance term changed");
            }
        };
        requireCurrent.run();
        try {
            var enrollment = selected.enroll(session, observed, policy, held, requireCurrent, deadline, workflow);
            requireCurrent.run();
            return Objects.requireNonNull(enrollment, "CDC watermark enrollment result");
        } catch (StaleEpochException stale) {
            throw stale;
        } catch (AccessDeniedException denied) {
            throw denied;
        } catch (StreamNotFoundException missing) {
            throw missing;
        } catch (SecurityException changed) {
            throw new AuthorizationDeniedException("Current CDC stream enrollment authority is required");
        } catch (CatalogBackendException | IllegalStateException unconfirmed) {
            var unavailable = unavailable("CDC watermark enrollment is unconfirmed for request " + caller.requestId());
            unavailable.addSuppressed(unconfirmed);
            throw unavailable;
        }
    }

    private static Authority.Observed read(Authority selected, Authority.Session session, String stream,
            Instant deadline, MetaCallDeadline workflow) {
        try {
            var observed = selected.read(session, stream, deadline, workflow);
            if (observed == null || observed.definition() == null || observed.state() == null) {
                throw unavailable("CDC stream definition is unavailable");
            }
            return observed;
        } catch (IOException failure) {
            var unavailable = unavailable("CDC stream definition is unavailable");
            unavailable.addSuppressed(failure);
            throw unavailable;
        }
    }

    private static ServiceUnavailableException unavailable(String message) {
        return new ServiceUnavailableException(message);
    }

    /** Production Meta membership, current ACL, exact definition read and original checkpoint command. */
    private static final class MetaAuthority implements Authority {
        private final Supplier<CoordinatorMetaRuntime> current;
        private final Supplier<MetaSourceObjects> objects;

        MetaAuthority(Supplier<CoordinatorMetaRuntime> current, Supplier<MetaSourceObjects> objects) {
            this.current = Objects.requireNonNull(current, "current");
            this.objects = Objects.requireNonNull(objects, "objects");
        }

        @Override
        public Session authorize(CdcLifecycleManager.Caller caller, Instant deadline, MetaCallDeadline workflow) {
            var runtime = required();
            var selection = new MetaTenantMembership(runtime.sourceCatalogAuthority(),
                    runtime::requireConfirmedReady)
                    .resolve(caller.principal(), caller.tenantClaim(), OptionalLong.empty(), deadline, workflow);
            var tenant = selection.active().tenant();
            var access = new CoordinatorMetaCatalogAuthority(runtime).read(tenant, caller.principal());
            var revision = access.revision();
            Runnable currentAccess = () -> {
                selection.requireCurrent().run();
                access.requireLive();
                runtime.requireConfirmedReady(workflow);
                workflow.requireLive();
            };
            currentAccess.run();
            return new Session(tenant, caller.principal(), revision, currentAccess);
        }

        @Override
        public Observed read(Session session, String stream, Instant deadline, MetaCallDeadline workflow)
                throws IOException {
            var runtime = required();
            var storage = objects.get();
            if (storage == null) throw unavailable("CDC stream definitions require protected source storage");
            var scope = new Scope(session.tenant(), session.principal(), session.revision());
            var rows = runtime.metadataScope().readList(MetadataListRequest.streamDefinitions(
                    StreamState.READ_SCHEMA, scope, Optional.of(stream)), deadline, workflow);
            session.requireCurrent().run();
            if (rows.isEmpty()) {
                throw new StreamNotFoundException(PangrovaErrorCode.STREAM_NOT_FOUND, "Stream not found: " + stream);
            }
            if (rows.size() != 1) throw new StaleEpochException(stream, 0);
            var row = rows.get(0);
            var state = MetaStreamDefinitions.readOriginal(scope, row, storage, workflow, session.requireCurrent());
            session.requireCurrent().run();
            return new Observed(row, state);
        }

        @Override
        public CdcWatermarkManager.Enrollment enroll(Session session, Observed observed, CdcWatermarkPolicy policy, long term,
                Runnable requireCurrent, Instant deadline, MetaCallDeadline workflow) {
            var runtime = required();
            var scope = new Scope(session.tenant(), session.principal(), session.revision());
            var checkpoints = new MetaStreamCheckpoints(runtime, scope, observed.definition(),
                    runtime.currentProcessFence(), term, deadline, workflow, requireCurrent);
            checkpoints.enrollWatermarkPolicy(observed.state(), policy);
            var snapshot = checkpoints.watermarkSnapshot(observed.state()).orElseThrow(() ->
                    unavailable("CDC watermark policy is not visible after enrollment"));
            var definition = observed.definition();
            return new CdcWatermarkManager.Enrollment(definition.name(), "stream:" + definition.checkpoint(), definition.epoch(),
                    policy.policyId(), policy.allowedLateness().getSeconds(), policy.allowedLateness().getNano(),
                    snapshot.state(), snapshot.historicalFrontier().orElse(null));
        }

        private CoordinatorMetaRuntime required() {
            var runtime = current.get();
            if (runtime == null) throw unavailable("CDC watermark enrollment requires a live MetaServer connection");
            return runtime;
        }
    }
}
