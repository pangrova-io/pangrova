package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;

import java.io.IOException;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** An elected maintenance read can select one version. Only a newly delivered permit can remove it. */
@Internal
public final class MaterializationGcOperation {
    private final Channel channel;
    private final ReadRoute route;
    private final CoordinatorProcessFence holder;
    private final long epoch;
    private final long authorization;
    private final MaterializationGcPlan plan;
    private final Instant expiry;
    private final MetaCallDeadline workflow;
    private final AtomicBoolean consumed = new AtomicBoolean();

    MaterializationGcOperation(Channel channel, ReadRoute route, CoordinatorProcessFence holder, long epoch,
            long authorization, ByteString row, Instant observed, Instant expiry, MetaCallDeadline workflow) {
        this.channel = channel;
        this.route = route;
        this.holder = holder;
        this.epoch = epoch;
        this.authorization = authorization;
        this.plan = MaterializationGcPlan.read(row, observed);
        this.expiry = expiry;
        this.workflow = workflow;
    }

    public String tenant() { return plan.tenant(); }
    public String catalog() { return plan.catalog(); }
    public String deployment() { return plan.deployment(); }
    public long revision() { return plan.revision(); }
    public String execution() { return plan.execution(); }
    public String root() { return plan.root(); }
    public String uri() { return plan.uri(); }
    public ExactObjectRevision version() { return plan.original().revision(); }
    public String checksum() { return plan.original().contentSha256(); }
    public Instant expiresAt() { return expiry; }

    @FunctionalInterface
    public interface ExactAction<T> {
        T apply(Runnable requireCurrent) throws IOException;
    }

    /** An unresolved prior issue has a read-only callback, even after a leadership change. */
    public void execute(CurrentCoordinatorEnrollment enrollment, Runnable requireCurrent,
            ExactAction<ExactObjectReclaimEvidence> reclaim, ExactAction<Optional<ExactObjectReclaimEvidence>> observe)
            throws IOException {
        if (!consumed.compareAndSet(false, true)) throw invalid("Already attempted metadata retirement");
        Runnable check = () -> {
            workflow.requireLive();
            requireCurrent.run();
            workflow.requireLive();
        };
        check.run();
        var issued = plan.prior();
        ExactObjectReclaimEvidence proof;
        if (issued.isEmpty()) {
            var permit = new AtomicReference<MaterializationGcPlan.Issuance>();
            SourceEffectPermit.enter(call(enrollment, issued, permit), SourceAuthorityEntered.Kind.NATIVE_PROVIDER,
                    expiry, workflow);
            issued = Optional.of(permit.get());
            check.run();
            proof = reclaim.apply(check);
        } else {
            MaterializationGcPlan.requireEnrollment(holder, enrollment);
            var observed = observe.apply(check);
            if (observed.isEmpty()) return;
            proof = observed.orElseThrow();
            if (proof.observation() != ExactObjectReclaimObservation.ALREADY_ABSENT) {
                throw invalid("Recovery requires read-only exact absence");
            }
        }
        check.run();
        if (!proof.revision().equals(version()) || !proof.checksumSha256().equals(checksum())) {
            throw invalid("Metadata retirement proof names another version");
        }
        if (!call(enrollment, issued, new AtomicReference<>()).mutate(expiry, workflow)) {
            throw new IllegalStateException("Original metadata retirement acknowledgement remains unresolved");
        }
    }

    private SourceMutationCall<Boolean> call(CurrentCoordinatorEnrollment enrollment,
            Optional<MaterializationGcPlan.Issuance> issued, AtomicReference<MaterializationGcPlan.Issuance> result) {
        var command = plan.command(route, holder, epoch, enrollment, authorization, issued, expiry);
        var request = command.request();
        return new SourceMutationCall<>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!command.receipt().equals(receipt.getMaterializationGcSha256())) {
                throw invalid("Different materialization retirement receipt");
            }
            result.set(new MaterializationGcPlan.Issuance(request.getOperationId(),
                    receipt.getAppliedRevision(), command.receipt()));
            return true;
        }, reason -> {
            throw new IllegalStateException("Materialization metadata retirement refused " + reason);
        }, false);
    }
}
