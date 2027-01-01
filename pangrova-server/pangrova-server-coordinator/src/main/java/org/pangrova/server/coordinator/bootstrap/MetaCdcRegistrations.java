package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.metastore.client.CdcAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.query.api.exception.IdempotencyConflictException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager;
import org.pangrova.streaming.api.watermark.CdcWatermarkManager;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Supplier;

/** Bind the authenticated HTTP caller and original request to the current source route. */
final class MetaCdcRegistrations implements CdcLifecycleManager, CdcWatermarkManager {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private static final long HEARTBEAT_INTERVAL_MS = 30_000;
    private static final long LEASE_TTL_MS = 90_000;
    private final Supplier<CoordinatorMetaRuntime> current;
    private final MetaCdcWatermarks watermarks;

    MetaCdcRegistrations(Supplier<CoordinatorMetaRuntime> current) {
        this(current, OptionalLong::empty, () -> null);
    }

    MetaCdcRegistrations(Supplier<CoordinatorMetaRuntime> current, Supplier<OptionalLong> term,
            Supplier<MetaSourceObjects> objects) {
        this.current = java.util.Objects.requireNonNull(current);
        this.watermarks = new MetaCdcWatermarks(current, term, objects);
    }

    @Override
    public CdcWatermarkManager.Enrollment enroll(Caller caller, String streamName, Duration allowedLateness) {
        return watermarks.enroll(caller, streamName, allowedLateness);
    }

    @Override
    public CdcRegistrationResult register(Caller caller, String consumerId, int maxConcurrentWrites,
                                          long maxPendingBytes) {
        var registration = new CdcAuthorityClient.Registration(consumerId, maxConcurrentWrites, maxPendingBytes);
        var streamId = submit(caller, tenant -> CdcAuthorityClient.Command.register(
                tenant, caller.principal(), caller.requestId(), registration));
        return new CdcRegistrationResult(streamId.toString(), maxConcurrentWrites, maxPendingBytes,
                HEARTBEAT_INTERVAL_MS, LEASE_TTL_MS);
    }

    @Override
    public void heartbeat(Caller caller, UUID streamId) {
        submit(caller, tenant -> new CdcAuthorityClient.Command(
                tenant, caller.principal(), caller.requestId(), streamId, Optional.empty()));
    }

    private UUID submit(Caller caller, java.util.function.Function<String, CdcAuthorityClient.Command> selected) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var runtime = current.get();
        if (runtime == null) throw new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                "CDC registration requires a live MetaServer connection");
        var selection = new MetaTenantMembership(runtime.sourceCatalogAuthority(), runtime::requireConfirmedReady)
                .resolve(caller.principal(), caller.tenantClaim(), OptionalLong.empty(), deadline, workflow);
        String tenant = selection.active().tenant();
        if (caller.requestedTenant() != null && !tenant.equals(caller.requestedTenant())) throw denied();
        var actor = runtime.sourceActor(deadline);
        var command = selected.apply(tenant);
        var result = runtime.cdcAuthority().submitRequest(command, actor, deadline, workflow, selection.requireCurrent());
        if (result instanceof CdcAuthorityClient.Confirmed) return command.streamId();
        if (result instanceof CdcAuthorityClient.Refused refusal) {
            if (refusal.reason() == Reason.PERMISSION_DENIED) throw denied();
            if (refusal.reason() == Reason.CONFLICT) throw new IdempotencyConflictException();
            throw new PangrovaException(PangrovaErrorCode.STREAMING_CDC_PARSE_ERROR,
                    "CDC lease refused: " + refusal.reason());
        }
        throw unavailable(caller);
    }

    private static AuthorizationDeniedException denied() {
        return new AuthorizationDeniedException("Current CDC consumer ownership is required");
    }

    private static PangrovaException unavailable(Caller caller) {
        return new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                "CDC operation is unconfirmed: " + caller.requestId());
    }
}
