package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceFinalizationSettlementExchange;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceFinalizationTaskExchange;
import org.pangrova.protocol.catalog.LanceFinalizationSourceExchange;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.StageSource;
import org.pangrova.protocol.catalog.LanceFinalizationCatalogExchange;
import org.pangrova.protocol.catalog.LanceFinalizationPlanContext;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.cert.X509Certificate;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Resolves the actual Coordinator task seal over the existing authenticated stage channel. */
@Internal
public final class LanceFinalizationTaskClient {
    private LanceFinalizationTaskClient() {}

    @FunctionalInterface
    public interface LocalResolver {
        LocalRole resolve(X509Certificate coordinator, LanceCompactionFinalCommand locator) throws IOException;
    }

    /** Worker-local source/transfer inputs deliberately carry no journal seal. */
    public record LocalRole(LanceFinalizationPlanContext.Expected context,
            CatalogLanceFinalizationOwner.Completion completion,
            Supplier<StageSource> originalSource, Runnable requireLiveRegistration) {
        public LocalRole {
            Objects.requireNonNull(context);
            Objects.requireNonNull(completion);
            Objects.requireNonNull(originalSource);
            Objects.requireNonNull(requireLiveRegistration);
            CatalogLanceFinalizationOwner.requireRole(context.role().assignment().role(), completion);
        }
    }

    /** Resolves the original catalog identity over the separately authenticated Coordinator channel. */
    public static org.pangrova.protocol.catalog.LanceFinalizationCatalogExchange.Opened readOriginalCatalog(
            CompactionStageChannel channel, LanceCompactionFinalCommand locator) throws IOException {
        var reply = openOriginalContext(channel, locator);
        reply.catalog().reopen(locator);
        return reply.catalog();
    }

    /** Reconstructs the original immutable request before separately reopening its exact Worker catalog. */
    public static LanceFinalizationPlanContext.Expected readOriginalContext(
            CompactionStageChannel channel, LanceCompactionFinalCommand locator) throws IOException {
        return openOriginalContext(channel, locator).reopen(locator);
    }

    /** Reads the existing immutable source roster without granting the Worker any database access. */
    public static StageSource readOriginalSource(CompactionStageChannel channel,
            LanceCompactionFinalCommand locator, LanceFinalizationPlanContext.Expected expected) throws IOException {
        return channel.exchange(LanceFinalizationSourceExchange.PATH, locator,
                LanceFinalizationSourceExchange.Opened.class,
                LanceFinalizationSourceExchange.MAX_FRAME_BYTES).reopen(locator, expected);
    }

    private static LanceFinalizationCatalogExchange.Resolved openOriginalContext(
            CompactionStageChannel channel, LanceCompactionFinalCommand locator) {
        return channel.exchange(LanceFinalizationCatalogExchange.PATH, locator,
                LanceFinalizationCatalogExchange.Resolved.class,
                LanceFinalizationCatalogExchange.MAX_CONTEXT_FRAME_BYTES);
    }

    public record SettlementGroup(int groupsInPage, Optional<LanceFinalizationSettlementExchange.Opened> stage) {}

    /** Resolves a single settled stage against the locally reopened immutable plan. */
    public static SettlementGroup readOriginalSettlement(CompactionStageChannel channel,
            LanceFinalizationSettlementExchange.Call call, CompactionPlan original) throws IOException {
        if (!call.locator().run().equals(original.run().runId())) {
            throw new IOException("Settlement request differs from the original maintenance run");
        }
        var reply = channel.exchange(LanceFinalizationSettlementExchange.PATH, call,
                LanceFinalizationSettlementExchange.Reply.class, LanceFinalizationSettlementExchange.MAX_FRAME_BYTES);
        reply.requireOriginal(call);
        if (reply.groupsInPage() > original.budget().maxGroupsPerPage()) {
            throw new IOException("Settlement page exceeds its original budget");
        }
        return new SettlementGroup(reply.groupsInPage(), reply.stage() == null
                ? Optional.empty() : Optional.of(reply.stage().reopen(original)));
    }

    /** Resolves the exact local storage scope for the authenticated original source. */
    @FunctionalInterface
    public interface LocalCatalog {
        OriginalSource open(X509Certificate coordinator, LanceFinalizationPlanContext.Expected expected)
                throws IOException;
    }

    /** The only transfer operation exposed by the already selected local provider. */
    @FunctionalInterface
    interface ProducerTransfer {
        CatalogLanceFinalizationOwner.Completion prepare(LanceFinalizationObjectClient objects,
                LanceCompactionFinalCommand locator, LanceFinalizationPlanContext.Expected expected,
                Supplier<StageSource> original);
    }

    /** Only the admitted local provider route; source authority remains with the Coordinator. */
    public record OriginalSource(ObjectLocation location, Runnable requireLiveRegistration,
            ProducerTransfer transfer) {
        public OriginalSource {
            Objects.requireNonNull(location);
            Objects.requireNonNull(requireLiveRegistration);
            Objects.requireNonNull(transfer);
        }

        static OriginalSource from(ObjectStoreAccessor accessor, ObjectLocation location, Runnable current) {
            Objects.requireNonNull(accessor);
            if (!accessor.supportsExactVersionReads() || accessor.storageType() != location.profile().type()) {
                throw new IllegalArgumentException("Lance Worker provider differs from the exact accepted source");
            }
            // Borrow the registered provider only inside the same final-slot transfer. Do not expose its handle.
            return new OriginalSource(location, current,
                    (objects, locator, expected, original) -> expected.role().assignment().indexedContributor() == null
                            ? objects.producer(locator, expected, accessor, location, current)
                            : objects.indexedProducer(locator, expected, accessor, location, current, original));
        }
    }

    /** Builds the role from original context, local source, and the assigned final-slot session. */
    public static LocalResolver catalogOriginal(CompactionStageChannel channel, LocalCatalog local) {
        Objects.requireNonNull(local);
        var objects = new LanceFinalizationObjectClient(channel);
        return (certificate, locator) -> {
            var expected = readOriginalContext(channel, locator);
            var source = local.open(certificate, expected);
            if (!expected.source().exactRevisionScopeSha256().equals(source.location().revisionScopeSha256())) {
                throw new IllegalArgumentException("Lance Worker provider differs from the exact accepted source");
            }
            var current = source.requireLiveRegistration();
            current.run();
            Supplier<StageSource> originalSource = () -> {
                try {
                    return readOriginalSource(channel, locator, expected);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            };
            CatalogLanceFinalizationOwner.Completion completion;
            if (locator.role() == LanceFinalizationRole.PRODUCER) {
                completion = source.transfer().prepare(objects, locator, expected, originalSource);
            } else if (expected.role().assignment().indexedContributor() != null) {
                completion = new CatalogLanceFinalizationOwner.ObserveIndexed(
                        () -> objects.indexedObserverInput(locator, expected, originalSource.get(), current));
            } else {
                completion = objects.observer(locator, expected, current);
            }
            return new LocalRole(expected, completion, originalSource, current);
        };
    }

    private static TaskAdmissionSealRequest readSeal(CompactionStageChannel channel,
            LanceCompactionFinalCommand locator, LanceCompactionFinalWorkerLease assignment) throws IOException {
        var reply = channel.exchange(LanceFinalizationTaskExchange.PATH, locator,
                LanceFinalizationTaskExchange.Opened.class);
        return reply.reopen(locator, assignment);
    }

    /** The local resolver still owns source and provider access; it cannot supply the journal seal itself. */
    public static CatalogLanceFinalizationOwner.OriginalResolver bind(CompactionStageChannel channel,
            LocalResolver resolver) {
        Objects.requireNonNull(channel);
        Objects.requireNonNull(resolver);
        return (certificate, locator) -> {
            var original = resolver.resolve(certificate, locator);
            var context = original.context();
            var assignment = context.role().assignment();
            locator.requireOriginal(assignment.role(), context.role().invocation());
            original.requireLiveRegistration().run();
            var seal = readSeal(channel, locator, assignment);
            original.requireLiveRegistration().run();
            Runnable requireDurable = () -> {
                try {
                    if (!seal.equals(readSeal(channel, locator, assignment))) {
                        throw new IllegalStateException("Original Lance finalization seal changed");
                    }
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            };
            return new CatalogLanceFinalizationOwner.Issued(context, seal,
                    new LanceFinalizationStageFeed(locator, context.plan(),
                            call -> readOriginalSettlement(channel, call, context.plan())),
                    original.completion(), original.originalSource(),
                    original.requireLiveRegistration(), requireDurable);
        };
    }
}
