package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Role;
import org.pangrova.protocol.catalog.LanceFinalizationSettlementExchange;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalIdentity;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceFinalizationTaskExchange;
import org.pangrova.protocol.catalog.LanceFinalizationSourceExchange;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.StageSource;
import org.pangrova.protocol.catalog.LanceFinalizationCatalogExchange;
import org.pangrova.protocol.catalog.LanceFinalizationPlanContext;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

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
    public record LocalRole(FinalizationDispatch dispatch, FinalIdentity identity, SourcePrepareInvocation invocation,
            CatalogLanceFinalizationOwner.Completion completion,
            Supplier<StageSource> originalSource, Runnable requireLiveRegistration) {
        public LocalRole {
            Objects.requireNonNull(dispatch);
            Objects.requireNonNull(identity);
            Objects.requireNonNull(invocation);
            Objects.requireNonNull(completion);
            Objects.requireNonNull(originalSource);
            Objects.requireNonNull(requireLiveRegistration);
            CatalogLanceFinalizationOwner.requireRole(dispatch, completion);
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

    /** Reopens the exact source and storage scope through the installed local catalog, not incoming JSON. */
    @FunctionalInterface
    public interface LocalCatalog {
        OriginalSource open(X509Certificate coordinator, LanceFinalizationPlanContext.Expected expected)
                throws IOException;
    }

    /** Exact Worker catalog source and its locally admitted, version-aware provider accessor. */
    public record OriginalSource(SourceSnapshot source, ObjectStoreAccessor accessor, ObjectLocation location,
            Runnable requireLiveRegistration) {
        public OriginalSource {
            Objects.requireNonNull(source);
            Objects.requireNonNull(accessor);
            Objects.requireNonNull(location);
            Objects.requireNonNull(requireLiveRegistration);
        }
    }

    /** Builds the role from original context, local source, and the assigned final-slot session. */
    public static LocalResolver catalogOriginal(CompactionStageChannel channel, LocalCatalog local) {
        Objects.requireNonNull(local);
        var objects = new LanceFinalizationObjectClient(channel);
        return (certificate, locator) -> {
            var expected = readOriginalContext(channel, locator);
            var source = local.open(certificate, expected);
            var dispatch = expected.bind(source.source());
            var current = source.requireLiveRegistration();
            current.run();
            CatalogLanceFinalizationOwner.Completion completion = locator.role() == Role.PRODUCER
                    ? objects.producer(locator, dispatch, expected.identity(), source.accessor(),
                            source.location(), current)
                    : objects.observer(locator, dispatch, expected.identity(), current);
            return new LocalRole(dispatch, expected.identity(), expected.role().invocation(), completion, () -> {
                try {
                    return readOriginalSource(channel, locator, expected);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }, current);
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
            var assignment = original.dispatch().lease();
            locator.requireOriginal(assignment.role(), original.invocation());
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
            return new CatalogLanceFinalizationOwner.Issued(original.dispatch(), original.identity(),
                    original.invocation(), seal,
                    new LanceFinalizationStageFeed(locator, original.dispatch().admission().plan(),
                            call -> readOriginalSettlement(channel, call, original.dispatch().admission().plan())),
                    original.completion(), original.originalSource(),
                    original.requireLiveRegistration(), requireDurable);
        };
    }
}
