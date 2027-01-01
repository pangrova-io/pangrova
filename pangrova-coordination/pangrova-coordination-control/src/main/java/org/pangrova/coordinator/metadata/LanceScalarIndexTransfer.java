// SPDX-License-Identifier: Apache-2.0
package org.pangrova.coordinator.metadata;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence.Prepared;
import org.pangrova.protocol.catalog.enums.LanceIndexObjectRole;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutRequest;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.security.api.secret.SecretResolver;

/** The private Worker stage owns INDEX bytes. Only its small joined transaction and manifest travel here. */
public final class LanceScalarIndexTransfer {
    private LanceScalarIndexTransfer() {}

    public interface Slots {
        void requireCurrent();
        void start(int ordinal, UUID id, Optional<LanceScalarIndexMemberPutRequest> request);
        LanceScalarIndexMemberPutResult submit(LanceScalarIndexMemberPutRequest request) throws IOException;
        void acknowledge(ExactReceipt verified, Optional<LanceScalarIndexMemberPutResult> member);
    }

    public static RuntimeCommandResponse dispatch(NativeDatasetControlClient client, WorkerInfo worker,
            RuntimeCommand command, long deadline) {
        return client.call(WorkerNativeDatasetControl.workerEndpoint(worker), command, deadline);
    }

    public static LanceScalarIndexEvidence.Verified publish(CatalogDescriptor catalog, SecretResolver secrets,
            Prepared prepared, Slots slots) throws IOException {
        var original = prepared.request();
        var source = original.proposal().source().reference();
        return new ManagedSourceMutationStorage(secrets).executeScalarIndex(catalog, source, (accessor, location) -> {
            var outputs = prepared.candidate().outputs();
            for (var output : outputs) {
                var expected = ReservedObjectTransfer.preflight(accessor, location, output.relativePath(),
                        output.target().sizeBytes(), output.sha256());
                if (!expected.target().equals(output.target())) {
                    throw new SecurityException("B-tree provider output differs from its accepted source scope");
                }
            }
            var verified = new ArrayList<ExactReceipt>(outputs.size());
            for (int ordinal = 0; ordinal < outputs.size(); ordinal++) {
                var output = outputs.get(ordinal);
                var id = UUID.randomUUID();
                var request = output.role() == LanceIndexObjectRole.INDEX
                        ? Optional.of(LanceScalarIndexEvidence.memberPut(prepared, id, ordinal,
                                original.lease(), Optional.empty()))
                        : Optional.<LanceScalarIndexMemberPutRequest>empty();
                slots.requireCurrent();
                slots.start(ordinal, id, request);
                slots.requireCurrent();
                ExactObjectRevision revision;
                var member = Optional.<LanceScalarIndexMemberPutResult>empty();
                boolean joined = true;
                if (request.isPresent()) {
                    var result = slots.submit(request.orElseThrow());
                    var acknowledgement = LanceScalarIndexEvidence.requireMemberPut(prepared, request.get(), result);
                    revision = acknowledgement.receipt().revision();
                    joined = acknowledgement.sdkJoined();
                    member = Optional.of(result);
                } else {
                    try (var input = prepared.candidate().metadataBytes(output).orElseThrow().newInput()) {
                        revision = ReservedObjectTransfer.putOriginal(accessor, location, output.relativePath(),
                                output.target(), input, "application/octet-stream");
                    }
                }
                var proof = ReservedObjectTransfer.verifyOriginal(accessor, location, output.relativePath(),
                        new ReservedObjectTransfer.Intent(output.target(), output.sha256()), revision, slots::requireCurrent);
                var receipt = output.verified(source.datasetUri(), proof.revision(), proof.sha256());
                slots.acknowledge(receipt, member);
                if (!joined) throw new IllegalStateException("Unjoined B-tree payload; do not resend");
                verified.add(receipt);
            }
            return LanceScalarIndexEvidence.requireVerified(prepared, verified);
        });
    }
}
