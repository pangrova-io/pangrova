package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceFinalizationTaskExchange;

import java.util.Objects;

/** Resolves the actual Coordinator task seal over the existing authenticated stage channel. */
@Internal
public final class LanceFinalizationTaskClient {
    private LanceFinalizationTaskClient() {}

    /** The local resolver still owns source and provider access; it cannot supply the journal seal itself. */
    public static CatalogLanceFinalizationOwner.OriginalResolver bind(CompactionStageChannel channel,
            CatalogLanceFinalizationOwner.OriginalResolver resolver) {
        Objects.requireNonNull(channel);
        Objects.requireNonNull(resolver);
        return (certificate, locator) -> {
            var original = resolver.requireIssued(certificate, locator);
            var assignment = original.dispatch().lease();
            locator.requireOriginal(assignment.role(), original.invocation());
            original.requireLiveRegistration().run();
            var reply = channel.exchange(LanceFinalizationTaskExchange.PATH, locator,
                    LanceFinalizationTaskExchange.Opened.class);
            var seal = reply.reopen(locator, assignment);
            original.requireLiveRegistration().run();
            return new CatalogLanceFinalizationOwner.Issued(original.dispatch(), original.identity(),
                    original.invocation(), seal, original.stages(), original.completion(),
                    original.requireLiveRegistration());
        };
    }
}
