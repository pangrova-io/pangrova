package org.pangrova.query.runtime;

import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/** Delivers only the post-admission, freshly authenticated HTTP retry, without passing a candidate's grant. */
final class OrdinaryRetryObservation {
    private static final Logger LOG = LoggerFactory.getLogger(OrdinaryRetryObservation.class);
    private final AtomicReference<Consumer<QueryManager.OrdinaryQueryRetry>> receiver = new AtomicReference<>();

    void install(Consumer<QueryManager.OrdinaryQueryRetry> observer) {
        if (!receiver.compareAndSet(null, Objects.requireNonNull(observer))) {
            throw new IllegalStateException("An ordinary query retry observer is already installed");
        }
    }

    boolean installed() { return receiver.get() != null; }

    void offer(boolean authenticatedOrdinary, QueryAcceptance previous, QueryAcceptanceRequest request,
            String sql, QuerySession session) {
        var observer = receiver.get();
        if (!authenticatedOrdinary || observer == null || !request.explicitKey()
                || session.sqlSessionAdmission().isPresent() || session.userIdentity() == null
                || !previous.principal().equals(session.userIdentity().principal())
                || session.tenantId() == null || session.tenantId().isBlank()
                || !previous.idempotencyKeyDigest().equals(request.idempotencyKeyDigest())
                || !previous.requestFingerprint().equals(request.requestFingerprint())) {
            return;
        }
        var fresh = new QueryAcceptanceRequest(request.principal(), request.idempotencyKeyDigest(),
                request.requestFingerprint(), null, true);
        try {
            observer.accept(new QueryManager.OrdinaryQueryRetry(previous, fresh, sql,
                    session.withQueryId(previous.receipt().queryId())));
        } catch (RuntimeException failure) {
            // An optional retry must not replace or invalidate the original durable receipt.
            LOG.warn("event=query_resume_observation_failed queryId={} failureType={}",
                    previous.receipt().queryId(), failure.getClass().getSimpleName());
        }
    }
}
