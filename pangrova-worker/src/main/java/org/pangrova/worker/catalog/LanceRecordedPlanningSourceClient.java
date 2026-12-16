package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.catalog.LanceRecordedPlanningExchange;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.function.Consumer;

/** Reopens the original journal evidence over the registered Worker's existing private Coordinator channel. */
@Internal
public final class LanceRecordedPlanningSourceClient implements CatalogLanceRecordedPlanningOwner.OriginalResolver {
    private final CompactionStageChannel channel;
    private final Consumer<X509Certificate> authenticateCoordinator;
    private final Runnable requireLiveRegistration;

    /** Shares the owning backend's bounded transport; this client does not extend its lifetime. */
    public LanceRecordedPlanningSourceClient(CompactionStageChannel channel,
            Consumer<X509Certificate> authenticateCoordinator, Runnable requireLiveRegistration) {
        this.channel = Objects.requireNonNull(channel);
        this.authenticateCoordinator = Objects.requireNonNull(authenticateCoordinator);
        this.requireLiveRegistration = Objects.requireNonNull(requireLiveRegistration);
    }

    @Override
    public CatalogLanceRecordedPlanningOwner.Issued requireOriginal(X509Certificate coordinator,
            LanceRecordedPlanningCommand locator) throws IOException {
        authenticateCoordinator.accept(coordinator);
        requireLiveRegistration.run();
        var reply = Objects.requireNonNull(channel.exchange(LanceRecordedPlanningExchange.PATH, locator,
                LanceRecordedPlanningExchange.Opened.class));
        var original = reply.reopen(locator);
        requireLiveRegistration.run();
        return new CatalogLanceRecordedPlanningOwner.Issued(original.request(), original.source(), original.profile(),
                original.seal(), requireLiveRegistration);
    }
}
