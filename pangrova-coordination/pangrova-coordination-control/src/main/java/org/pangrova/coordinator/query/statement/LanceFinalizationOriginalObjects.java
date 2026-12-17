package org.pangrova.coordinator.query.statement;

import org.pangrova.protocol.catalog.enums.LanceCompactionStageOperation;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceCompactionIndexCandidate;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.IndexedFinalObjects;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.StageSource;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceCompactionStageExchange;
import org.pangrova.protocol.catalog.LanceFinalizationObjectExchange;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Physical receipts for the authenticated original publication; this endpoint never writes or publishes a snapshot. */
final class LanceFinalizationOriginalObjects {
    private LanceFinalizationOriginalObjects() {}

    static Object execute(LanceCompactionAuthority.FinalPublication publication, LanceFinalizationRole role,
            LanceFinalizationObjectExchange.Call call) throws IOException {
        return execute(publication, role, call, null);
    }

    static Object execute(LanceCompactionAuthority.FinalPublication publication, LanceFinalizationRole role,
            LanceFinalizationObjectExchange.Call call, StageSource source) throws IOException {
        var operation = call.operation();
        if (role != call.locator().role()
                || (role == LanceFinalizationRole.OBSERVER && operation != LanceCompactionStageOperation.ACTIVE
                        && operation != LanceCompactionStageOperation.VERIFIED)) {
            throw new IllegalArgumentException("Lance finalization operation is not allowed for the original role");
        }
        var identity = publication.identity();
        var session = publication.objects();
        session.requireActive();
        var indexed = source == null ? null : new Indexed(publication, source);
        return switch (operation) {
            case ACTIVE -> true;
            case OPEN -> (indexed == null ? publication.reopenOriginalOutputs() : indexed.open()).stream()
                    .map(LanceCompactionStageExchange.SlotState::of).toList();
            case VERIFIED -> indexed == null ? verified(publication) : indexed.verified();
            case RESERVE -> {
                if (indexed != null) {
                    var declaration = CompactionStageFrames.read(call.data(),
                            LanceFinalizationObjectExchange.IndexedReserve.class);
                    yield indexed.reserve(declaration).stream()
                            .map(LanceCompactionStageExchange.SlotState::of).toList();
                }
                var outputs = Arrays.asList(CompactionStageFrames.read(call.data(), Output[].class));
                requirePair(identity, outputs);
                yield session.reserveAll(outputs).stream().map(LanceCompactionStageExchange.SlotState::of).toList();
            }
            case START -> {
                session.start(slot(identity, indexed, CompactionStageFrames.read(call.data(), Slot.class)));
                yield true;
            }
            case ACKNOWLEDGE -> {
                var ack = CompactionStageFrames.read(call.data(), LanceCompactionStageExchange.Acknowledged.class);
                session.acknowledge(slot(identity, indexed, ack.slot()), ack.revision());
                yield true;
            }
            case OBSERVED -> session.acknowledged(
                    slot(identity, indexed, CompactionStageFrames.read(call.data(), Slot.class)));
            case CONFIRM -> {
                var proof = CompactionStageFrames.read(call.data(), LanceCompactionStageExchange.Confirmed.class);
                yield session.confirm(slot(identity, indexed, proof.slot()), proof.revision(), proof.sha256());
            }
        };
    }

    private static List<ExactReceipt> verified(
            LanceCompactionAuthority.FinalPublication publication) {
        var confirmed = publication.reopenVerifiedMetadata();
        return List.of(confirmed.manifest(), confirmed.transaction());
    }

    private static void requirePair(LanceCompactionAuthority.FinalIdentity identity, List<Output> outputs) {
        if (outputs.size() != 2 || !outputs.stream().map(Output::uri).collect(Collectors.toSet()).equals(
                Set.of(identity.manifestUri(), identity.transactionUri()))
                || outputs.stream().anyMatch(output -> !validSize(output))) {
            throw new IllegalArgumentException("Expected the complete original Lance final metadata pair");
        }
    }

    private static Slot slot(LanceCompactionAuthority.FinalIdentity identity, Indexed indexed, Slot slot) {
        if (indexed != null) {
            return indexed.open().stream().map(Recorded::slot).filter(slot::equals).findFirst().orElseThrow(() ->
                    new IllegalArgumentException("Slot is not in the original indexed finalization roster"));
        }
        var output = slot.output();
        if ((!identity.manifestUri().equals(output.uri()) && !identity.transactionUri().equals(output.uri()))
                || !validSize(output) || !identity.scopeSha256().equals(slot.target().scopeSha256())) {
            throw new IllegalArgumentException("Slot is not one of the original Lance final metadata objects");
        }
        return slot;
    }

    private record Indexed(LanceCompactionAuthority.FinalPublication publication, StageSource source) {
        Indexed {
            if (!(publication.objects() instanceof IndexedFinalObjects) || source.btreeContributor().isEmpty()) {
                throw new IllegalArgumentException("The original indexed finalization ledger is unavailable");
            }
        }

        IndexedFinalObjects objects() {
            return (IndexedFinalObjects) publication.objects();
        }

        List<Recorded> reserve(LanceFinalizationObjectExchange.IndexedReserve declaration) {
            return objects().reserveIndexedAll(declaration.freeze(source, publication.identity()));
        }

        List<Recorded> open() {
            var recorded = objects().reopenIndexedFinalOutputs();
            if (!recorded.isEmpty()) inventory(recorded);
            return recorded;
        }

        List<ExactReceipt> verified() {
            var recorded = objects().reopenIndexedFinalOutputs();
            return inventory(recorded).requireVerifiedSlots(recorded);
        }

        LanceCompactionIndexCandidate.CompleteInventory inventory(List<Recorded> original) {
            return LanceCompactionIndexCandidate.reopen(source, publication.identity(),
                    original.stream().map(row -> row.slot().output()).toList());
        }
    }

    private static boolean validSize(Output output) {
        return output.bytes() > 0 && output.bytes() <= LanceCompactionAuthority.MAX_FINAL_METADATA_BYTES;
    }
}
