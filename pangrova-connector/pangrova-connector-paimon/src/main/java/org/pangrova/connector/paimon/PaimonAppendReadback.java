package org.pangrova.connector.paimon;

import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.OriginalSdkWriteIssuance;
import org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt;
import org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/** Validate the elected SDK message, then read only its acknowledged versions after redo is durable. */
final class PaimonAppendReadback {
    private PaimonAppendReadback() {}

    static void verify(OriginalSdkWriteIssuance winner, byte[] wire, Map<String, String> resolved,
            Runnable checkpoint) throws IOException {
        var location = PaimonObjectStoreCatalog.retainedRoute(resolved, winner.scope().tableRoot());
        verify(winner, wire, location, () -> ObjectStoreProviders.openExplicit(location.profile()), checkpoint);
    }

    static void verify(OriginalSdkWriteIssuance winner, byte[] wire, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> providers, Runnable checkpoint) throws IOException {
        var receipts = inventory(winner, wire);
        if (receipts.isEmpty()) return;
        var scope = winner.scope();
        PaimonCatalogAppendSession.requireRetainedRoute(scope, location);
        checkpoint.run();
        try (var provider = providers.get()) {
            var accessor = provider.accessor(location.profile());
            for (var receipt : receipts) {
                String relative = receipt.uri().substring(scope.tableRoot().length() + 1);
                var intent = new ReservedObjectTransfer.Intent(location.exactTarget(relative,
                        receipt.revision().sizeBytes()), receipt.sha256());
                ReservedObjectTransfer.verifyOriginal(accessor, location, relative, intent, receipt.revision(),
                        checkpoint);
            }
        }
        checkpoint.run();
    }

    static List<ExactReceipt> inventory(OriginalSdkWriteIssuance winner, byte[] wire) throws IOException {
        var receipts = new ArrayList<ExactReceipt>();
        if (winner instanceof PaimonIssuedWrite single) {
            if (PaimonEmptyAppendReceipt.isEnvelope(wire)) {
                return empty(PaimonEmptyAppendReceipt.issued(single), wire);
            }
            var receipt = PaimonWorkerWriteReceipt.decode(wire);
            receipt.requireAllocation(single);
            PaimonIssuedMessage.decode(receipt, single.root().schemaId(), Math.max(0, single.baseSnapshot()));
            receipts.add(receipt.object());
        } else if (winner instanceof PaimonFixedIssuedOutputs fixed
                && (fixed.mode() == PaimonFixedWriteMode.APPEND
                || fixed.mode() == PaimonFixedWriteMode.PRIMARY_KEY_INSERT)) {
            if (PaimonEmptyAppendReceipt.isEnvelope(wire)) {
                return empty(PaimonEmptyAppendReceipt.issued(fixed), wire);
            }
            var receipt = PaimonFixedWorkerWriteReceipt.decode(wire);
            receipt.requireAllocation(fixed);
            for (var bucket : receipt.results()) {
                PaimonFixedAppendMessages.decode(bucket, fixed.bucketCount(), fixed.original().root().schemaId(),
                        Math.max(0, fixed.baseSnapshot()), fixed.scope().tableRoot(), fixed.mode());
                for (var output : bucket.outputs()) receipts.add(output.object());
            }
        } else {
            throw new IllegalArgumentException("Expected an original Paimon INSERT");
        }
        requireBound(winner.scope(), receipts);
        return List.copyOf(receipts);
    }

    private static List<ExactReceipt> empty(PaimonEmptyAppendReceipt expected, byte[] wire) {
        if (!Arrays.equals(expected.encode(), wire)) {
            throw new SecurityException("Empty INSERT receipt belongs to a different Paimon allocation");
        }
        return List.of();
    }

    private static void requireBound(CatalogObjectMembership.Scope scope, List<ExactReceipt> objects) {
        long remaining = PaimonWriteStage.MAX_SPOOL_BYTES;
        if (objects.isEmpty()) throw new IllegalArgumentException("Missing Paimon output inventory");
        for (var receipt : objects) {
            receipt.toMembershipReceipt(scope);
            long size = receipt.revision().sizeBytes();
            if (size <= 0 || size > remaining) throw new IllegalArgumentException("Paimon output exceeds its limit");
            remaining -= size;
        }
    }
}
