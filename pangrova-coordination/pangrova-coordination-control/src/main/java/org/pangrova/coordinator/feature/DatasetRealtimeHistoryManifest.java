package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.DatasetPhysicalLocator;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ReadPlanningLimits;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;

import java.time.Clock;
import java.util.List;
import java.util.Optional;

/** One originals-only event stage is indivisible; ordinary row-position locators are never used. */
final class DatasetRealtimeHistoryManifest {
    private DatasetRealtimeHistoryManifest() {}

    static Stored prepare(TrainingDatasetStatementService.RetainedHistoryRead history,
            TrainingDatasetLifecycleStore lifecycle, ReadRequest lease,
            RealtimeEventHistoryAuthority.ReadPlanner planner,
            RealtimeEventHistoryAuthority.HistoryReadGrant grant,
            RealtimeEventHistoryAuthority.HistoryReadTarget target,
            Clock clock) {
        var read = history.read();
        var version = read.version();
        var held = read.members().get(0).hold();
        var verifier = new DatasetPhysicalManifest.MemberVerifier(version, history.selector().exactScopeSha256(),
                history.selector(), held);
        var projection = physicalProjection(history);
        long horizon = version.definition().retentionUntil().toEpochMilli();
        var store = lifecycle.physicalManifests();
        read.validateOwner().accept(held);
        var manifest = DatasetStoredManifest.openOrSeal(lease.manifestSha256(), history.selector().exactScopeSha256(),
                store, lease.key(), read.intent(), clock, visitor -> {
                    String after = "";
                    int count = 0;
                    while (true) {
                        requirePreparing(lifecycle, lease, clock);
                        var limits = limits(lease);
                        var found = planner.observeRetainedRealtimeEventStage(history.connector(), history.selection(),
                                after, projection, limits, grant, target, horizon);
                        if (found.isEmpty()) break;
                        var stage = found.orElseThrow();
                        if (stage.original().stageSha256().compareTo(after) <= 0
                                || ++count > DatasetPhysicalManifest.MAX_ROOT_MEMBERS) {
                            throw new IllegalStateException(
                                    "Retained history stage traversal exceeds its original bound");
                        }
                        NativeRealtimeHistoryReadCodec.requireImmutableRetention(stage.selection(), horizon);
                        var split = NativeRealtimeHistoryReadCodec.split(held.source().id(), stage.selection(),
                                history.catalog());
                        visitor.accept(verifier.enroll(split));
                        if (stage.nextStageSha256().isEmpty()) break;
                        after = stage.nextStageSha256();
                    }
                    if (count == 0) throw new IllegalStateException("Original retained history has no committed stage");
                }, member -> decode(verifier, member, horizon));
        read.validateOwner().accept(held);
        return new Stored(manifest, projection);
    }

    static void requirePreparing(TrainingDatasetLifecycleStore lifecycle, ReadRequest lease, Clock clock) {
        var current = lifecycle.requireCurrentSnapshotRead(lease, clock.instant());
        if (!current.request().equals(lease) || current.state() != TrainingDatasetReadState.PREPARING) {
            throw new IllegalStateException("Retained history manifest lost its original read lease");
        }
    }

    static Stored reopen(TrainingDatasetStatementService.RetainedHistoryRead history,
            TrainingDatasetLifecycleStore lifecycle, Clock clock, String expectedPlanSha256) {
        var read = history.read();
        var hold = read.members().get(0).hold();
        var sourceScope = history.selector().exactScopeSha256();
        var verifier = new DatasetPhysicalManifest.MemberVerifier(read.version(), sourceScope,
                history.selector(), hold);
        read.validateOwner().accept(hold);
        long horizon = read.version().definition().retentionUntil().toEpochMilli();
        var manifest = DatasetStoredManifest.reopen(read.version().readManifestSha256().orElseThrow(), sourceScope,
                lifecycle.physicalManifests(), read.version().definition().key(), read.intent(), clock,
                expectedPlanSha256, member -> decode(verifier, member, horizon));
        read.validateOwner().accept(hold);
        return new Stored(manifest, physicalProjection(history));
    }

    private static List<String> physicalProjection(TrainingDatasetStatementService.RetainedHistoryRead history) {
        try {
            return NativeDatasetReadPlanCodec.physicalProjection(SubstraitPlanCodec.parse(
                    history.read().relation().planBytes())).requireHistorySource(
                            history.read().members().get(0).hold().source().id(), history.catalog());
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original protected history plan", malformed);
        }
    }

    private static DatasetStoredManifest.Decoded<Stage> decode(DatasetPhysicalManifest.MemberVerifier verifier,
            DatasetPhysicalManifest.Member member, long horizon) {
        var verified = verifier.verify(member);
        if (!(verified.locator() instanceof DatasetPhysicalLocator.RealtimeHistoryStage stage)) {
            throw new IllegalStateException("Stored member is not an original retained event stage");
        }
        NativeRealtimeHistoryReadCodec.requireImmutableRetention(
                verified.descriptor().getFileDetail().getLanceRealtimeHistory(), horizon);
        return new DatasetStoredManifest.Decoded<>(new Stage(verified.descriptor(), stage),
                stage.retainedBytes(member.split()));
    }

    static ReadPlanningLimits limits(ReadRequest lease) {
        return new ReadPlanningLimits(lease.expiresAt().toEpochMilli(),
                NativeRealtimeHistoryReadCodec.MAX_METADATA_BYTES);
    }

    /** The descriptor and revision came from the same verified immutable manifest member. */
    record Stage(DataSplit split, DatasetPhysicalLocator.RealtimeHistoryStage locator) {}

    record Stored(DatasetStoredManifest<Stage> manifest, List<String> physicalProjection) {
        Stored {
            physicalProjection = List.copyOf(physicalProjection);
        }

        DatasetStoredManifest.Member<Stage> requireMember(Optional<DatasetPhysicalSplitPlan.Checkpoint> from) {
            var cursor = from.filter(DatasetPhysicalSplitPlan.Checkpoint::exhausted)
                    .map(value -> {
                        if (value.confirmedPosition() != -1) {
                            throw new IllegalArgumentException("Retained event checkpoint has no row position");
                        }
                        return manifest.resume(value).orElseThrow(() ->
                                new IllegalStateException("Retained history has no further stage"));
                    }).orElseGet(() -> from.orElseGet(() -> manifest.begin().orElseThrow()));
            if (cursor.confirmedPosition() != -1 || cursor.exhausted()) {
                throw new IllegalArgumentException("History stage replay requires its whole unconfirmed stage");
            }
            var member = manifest.requireCheckpoint(cursor);
            if (!member.descriptor().split().getFileDetail().getLanceRealtimeHistory().getPhysicalProjectionList()
                    .equals(physicalProjection)) {
                throw new IllegalStateException(
                        "Retained event history differs from the original protected projection");
            }
            return member;
        }
    }

    static long readBytes(DataSplit split) {
        var selected = NativeRealtimeHistoryReadCodec.requireSelection(split.getFileDetail().getLanceRealtimeHistory(),
                split.getCatalog());
        long bytes = Math.addExact(selected.manifest().revision().sizeBytes(),
                selected.originalStage().revision().sizeBytes());
        for (var member : selected.members()) bytes = Math.addExact(bytes, member.revision().sizeBytes());
        return bytes;
    }
}
