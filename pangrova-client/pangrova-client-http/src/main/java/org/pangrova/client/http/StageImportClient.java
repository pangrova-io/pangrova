package org.pangrova.client.http;

import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.client.stage.StageImportRetirement;
import org.pangrova.common.client.stage.StageImportSource;
import org.pangrova.common.client.stage.StageImportSourcePage;
import org.pangrova.common.client.stage.StageImportStatus;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StageSourceSelection;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.pangrova.client.http.enums.StageImportHttpOperation.CANCEL;
import static org.pangrova.client.http.enums.StageImportHttpOperation.RETIRE_DISPLACED;
import static org.pangrova.client.http.enums.StageImportHttpOperation.STATUS;
import static org.pangrova.client.http.enums.StageImportHttpOperation.SOURCES;
import static org.pangrova.client.http.enums.StageImportHttpOperation.SUBMIT;

/** Explicit owner-authorized Stage import lifecycle borrowed from a PangrovaRestClient. */
public final class StageImportClient {
    private static final String PATH = "/v1/stage-imports";
    private static final long POLL_INTERVAL_MILLIS = 500;
    private static final long POLL_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(POLL_INTERVAL_MILLIS);
    private final StageImportTransport transport;

    StageImportClient(StageImportTransport transport) {
        this.transport = Objects.requireNonNull(transport);
    }

    /** Submits one exact caller-owned intent. Retain the UUID and request for explicit recovery. */
    public StageImportStatus submitImport(StageImportRequest request) {
        Objects.requireNonNull(request, "Stage import request");
        var receipt = requireIdentity(transport.exchange(SUBMIT, PATH, request, transport.requestTimeout(),
                StageImportStatus.class), request.importId());
        if (receipt.requestedSources() != request.selection().sources().size()
                || (receipt.requestSha256() != null
                        && !Sha256Digests.equalSha256(receipt.requestSha256(), request.requestSha256()))) {
            throw invalidReceipt();
        }
        return receipt;
    }

    /** Request one exact displaced-version collection pass. No automatic retry or physical locator is used. */
    public StageImportRetirement retireDisplaced(UUID importId, String manifestSha256, String sourceSha256) {
        Sha256Digests.requireSha256(manifestSha256, "Stage manifest");
        Sha256Digests.requireSha256(sourceSha256, "Stage source");
        var receipt = transport.exchange(RETIRE_DISPLACED, path(importId) + "/retire-displaced",
                java.util.Map.of("manifestSha256", manifestSha256, "sourceSha256", sourceSha256),
                transport.requestTimeout(), StageImportRetirement.class);
        if (!receipt.importId().equals(importId) || !Sha256Digests.equalSha256(receipt.manifestSha256(), manifestSha256)
                || !Sha256Digests.equalSha256(receipt.sourceSha256(), sourceSha256)) {
            throw invalidReceipt();
        }
        return receipt;
    }

    public StageImportStatus status(UUID importId) {
        return status(importId, transport.requestTimeout());
    }

    /** Recover a saved exact request using only the original authorized GET. Older replies are insufficient. */
    public StageImportStatus statusFor(StageImportRequest request) {
        Objects.requireNonNull(request, "Stage import request");
        var receipt = status(request.importId());
        if (receipt.requestedSources() != request.selection().sources().size()
                || !Sha256Digests.equalSha256(request.requestSha256(), receipt.requestSha256())) {
            throw invalidReceipt();
        }
        return receipt;
    }

    private StageImportStatus status(UUID importId, Duration timeout) {
        return requireIdentity(transport.exchange(STATUS, path(importId), null, timeout,
                StageImportStatus.class), importId);
    }

    public StageImportSourcePage sourcePage(UUID importId) {
        return sourcePage(importId, 0, StageImportSourcePage.DEFAULT_PAGE_SIZE);
    }

    /** Fetches one bounded live observation page, not media bytes or a frozen snapshot. */
    public StageImportSourcePage sourcePage(UUID importId, int offset, int limit) {
        requirePage(offset, limit);
        var page = transport.exchange(SOURCES, path(importId) + "/sources?offset=" + offset + "&limit=" + limit,
                null, transport.requestTimeout(), StageImportSourcePage.class);
        requireIdentity(page.status(), importId);
        int remaining = page.status().requestedSources() - offset;
        if (page.offset() != offset || remaining < 0 || page.sources().size() != Math.min(limit, remaining)) {
            throw invalidReceipt();
        }
        return page;
    }

    /** Iterates bounded live pages lazily; stopping early creates no additional requests or read lease. */
    public Iterable<StageImportSource> sources(UUID importId, int pageSize) {
        Objects.requireNonNull(importId, "import ID");
        requirePage(0, pageSize);
        return () -> new StageImportSourceIterator(this, importId, pageSize);
    }

    private static void requirePage(int offset, int limit) {
        if (offset < 0 || offset > StageSourceSelection.MAX_SOURCES
                || limit < 1 || limit > StageImportSourcePage.MAX_PAGE_SIZE) {
            throw new IllegalArgumentException("Invalid Stage source page bounds");
        }
    }

    /** Records cancellation intent; CANCEL_REQUESTED is not a drain or aborted receipt. */
    public StageImportStatus cancel(UUID importId) {
        return requireIdentity(transport.exchange(CANCEL, path(importId), null, transport.requestTimeout(),
                StageImportStatus.class), importId);
    }

    /** Waits only for a terminal receipt, with one monotonic deadline and no implicit cancellation. */
    public StageImportStatus await(UUID importId, Duration timeout) {
        Objects.requireNonNull(importId, "import ID");
        long budget = positiveNanos(timeout);
        long start = System.nanoTime();
        StageImportStatus previous = null;
        while (true) {
            long remaining = budget - (System.nanoTime() - start);
            if (remaining <= 0) throw waitExpired();
            var receipt = status(importId, Duration.ofNanos(remaining));
            remaining = budget - (System.nanoTime() - start);
            if (remaining <= 0) throw waitExpired();
            requireProgress(previous, receipt);
            if (receipt.terminal()) return receipt;
            previous = receipt;
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(remaining, POLL_INTERVAL_NANOS));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new PangrovaClientException("STAGE_IMPORT_WAIT_INTERRUPTED",
                        "Interrupted waiting for Stage import", interrupted);
            }
        }
    }

    static void requireProgress(StageImportStatus previous, StageImportStatus next) {
        if (previous == null) return;
        if (previous.requestedSources() != next.requestedSources()
                || previous.discoveredSources() > next.discoveredSources()
                || (previous.terminal() && (previous.state() != next.state()
                || !Objects.equals(previous.failureCode(), next.failureCode())))
                || (previous.requestSha256() != null
                && !Sha256Digests.equalSha256(previous.requestSha256(), next.requestSha256()))
                || (previous.manifestSha256() != null
                && !Sha256Digests.equalSha256(previous.manifestSha256(), next.manifestSha256()))) {
            throw invalidReceipt();
        }
    }

    private static long positiveNanos(Duration timeout) {
        Objects.requireNonNull(timeout, "Stage wait timeout");
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("Stage wait timeout must be positive");
        }
        try {
            return timeout.toNanos();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Stage wait timeout is too large", overflow);
        }
    }

    private static String path(UUID importId) {
        return PATH + "/" + Objects.requireNonNull(importId, "import ID");
    }

    private static StageImportStatus requireIdentity(StageImportStatus receipt, UUID importId) {
        if (!receipt.importId().equals(importId)) throw invalidReceipt();
        return receipt;
    }

    static PangrovaProtocolException invalidReceipt() {
        return new PangrovaProtocolException(ClientFailureCode.INVALID_STAGE_IMPORT_RESPONSE.code(),
                "Stage import response differs from the requested intent", -1);
    }

    private static PangrovaClientException waitExpired() {
        return new PangrovaClientException("STAGE_IMPORT_WAIT_TIMEOUT",
                "Stage import did not converge before deadline");
    }
}
