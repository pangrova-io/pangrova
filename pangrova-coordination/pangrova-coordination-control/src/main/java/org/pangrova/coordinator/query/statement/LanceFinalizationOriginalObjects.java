package org.pangrova.coordinator.query.statement;

import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Role;
import org.pangrova.protocol.catalog.LanceCompactionStageExchange;
import org.pangrova.protocol.catalog.LanceFinalizationObjectExchange;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Applies only the original publication's two metadata slots, never a new reservation, provider write or CAS. */
final class LanceFinalizationOriginalObjects {
    private LanceFinalizationOriginalObjects() {}

    static Object execute(LanceCompactionAuthority.FinalPublication publication, Role role,
            LanceFinalizationObjectExchange.Call call) throws IOException {
        var operation = call.operation();
        if (role != call.locator().role()
                || (role == Role.OBSERVER && operation != LanceCompactionStageExchange.Operation.ACTIVE
                        && operation != LanceCompactionStageExchange.Operation.VERIFIED)) {
            throw new IllegalArgumentException("Lance finalization operation is not allowed for the original role");
        }
        var identity = publication.identity();
        var session = publication.objects();
        session.requireActive();
        return switch (operation) {
            case ACTIVE -> true;
            case OPEN -> publication.reopenOriginalOutputs().stream()
                    .map(LanceCompactionStageExchange.SlotState::of).toList();
            case VERIFIED -> verified(publication);
            case RESERVE -> {
                var outputs = Arrays.asList(CompactionStageFrames.read(call.data(), Output[].class));
                requirePair(identity, outputs);
                yield session.reserveAll(outputs).stream().map(LanceCompactionStageExchange.SlotState::of).toList();
            }
            case START -> {
                session.start(slot(identity, CompactionStageFrames.read(call.data(), Slot.class)));
                yield true;
            }
            case ACKNOWLEDGE -> {
                var ack = CompactionStageFrames.read(call.data(), LanceCompactionStageExchange.Acknowledged.class);
                session.acknowledge(slot(identity, ack.slot()), ack.revision());
                yield true;
            }
            case OBSERVED -> session.acknowledged(slot(identity, CompactionStageFrames.read(call.data(), Slot.class)));
            case CONFIRM -> {
                var proof = CompactionStageFrames.read(call.data(), LanceCompactionStageExchange.Confirmed.class);
                yield session.confirm(slot(identity, proof.slot()), proof.revision(), proof.sha256());
            }
        };
    }

    private static List<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt> verified(
            LanceCompactionAuthority.FinalPublication publication) {
        var identity = publication.identity();
        var outputs = publication.objects().verifiedOutputs();
        var manifest = outputs.stream().filter(output -> identity.manifestUri().equals(output.uri()))
                .findFirst().orElseThrow(() -> new IllegalStateException("Original Lance manifest is not verified"));
        var transaction = outputs.stream().filter(output -> identity.transactionUri().equals(output.uri()))
                .findFirst().orElseThrow(() -> new IllegalStateException("Original Lance transaction is not verified"));
        publication.verifyMetadata(manifest, transaction);
        return List.of(manifest, transaction);
    }

    private static void requirePair(LanceCompactionAuthority.FinalIdentity identity, List<Output> outputs) {
        if (outputs.size() != 2 || !outputs.stream().map(Output::uri).collect(Collectors.toSet()).equals(
                Set.of(identity.manifestUri(), identity.transactionUri()))
                || outputs.stream().anyMatch(output -> !validSize(output))) {
            throw new IllegalArgumentException("Expected the complete original Lance final metadata pair");
        }
    }

    private static Slot slot(LanceCompactionAuthority.FinalIdentity identity, Slot slot) {
        var output = slot.output();
        if ((!identity.manifestUri().equals(output.uri()) && !identity.transactionUri().equals(output.uri()))
                || !validSize(output) || !identity.scopeSha256().equals(slot.target().scopeSha256())) {
            throw new IllegalArgumentException("Slot is not one of the original Lance final metadata objects");
        }
        return slot;
    }

    private static boolean validSize(Output output) {
        return output.bytes() > 0 && output.bytes() <= LanceCompactionAuthority.MAX_FINAL_METADATA_BYTES;
    }
}
