package org.pangrova.client.http;

import org.pangrova.common.client.stage.StageImportSource;
import org.pangrova.common.client.stage.StageImportSourcePage;
import org.pangrova.common.client.stage.StageImportStatus;
import org.pangrova.common.enums.StageDiscoveryFailureCode;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

/** Holds at most one live metadata page; each iterator owns its own continuation evidence. */
final class StageImportSourceIterator implements Iterator<StageImportSource> {
    private final StageImportClient client;
    private final UUID importId;
    private final int pageSize;
    private List<StageImportSource> page = List.of();
    private int index;
    private Integer nextOffset = 0;
    private StageImportStatus previousStatus;
    private String previousPath;
    private boolean startedWithRejection;
    private boolean rejectionSeen;

    StageImportSourceIterator(StageImportClient client, UUID importId, int pageSize) {
        this.client = client;
        this.importId = importId;
        this.pageSize = pageSize;
    }

    @Override
    public boolean hasNext() {
        if (index < page.size()) return true;
        if (nextOffset == null) return false;
        // The consumed page no longer owns memory while the next bounded observation is decoded.
        page = List.of();
        index = 0;
        try {
            var next = client.sourcePage(importId, nextOffset, pageSize);
            StageImportClient.requireProgress(previousStatus, next.status());
            if (!next.sources().isEmpty() && previousPath != null
                    && previousPath.compareTo(next.sources().get(0).relativePath()) >= 0) {
                throw StageImportClient.invalidReceipt();
            }
            requireRejectionProgress(next);
            page = next.sources();
            index = 0;
            nextOffset = next.nextOffset();
            previousStatus = next.status();
            if (!page.isEmpty()) previousPath = page.get(page.size() - 1).relativePath();
            return !page.isEmpty();
        } catch (RuntimeException failure) {
            // Recovery requires a new explicit iterator; never replay a failed observation implicitly.
            nextOffset = null;
            page = List.of();
            index = 0;
            throw failure;
        }
    }

    private void requireRejectionProgress(StageImportSourcePage next) {
        if (previousStatus == null) {
            startedWithRejection = StageDiscoveryFailureCode.matches(next.status().failureCode());
        }
        boolean rejected = next.sources().stream().anyMatch(source -> source.discoveryFailureCode() != null);
        if (rejected && rejectionSeen) throw StageImportClient.invalidReceipt();
        rejectionSeen |= rejected;
        // A late failure may refer to a source on an earlier live page; only an initially
        // terminal traversal can require that its sole rejection has been observed.
        if (next.nextOffset() == null && startedWithRejection && !rejectionSeen) {
            throw StageImportClient.invalidReceipt();
        }
    }

    @Override
    public StageImportSource next() {
        if (!hasNext()) throw new NoSuchElementException();
        return page.get(index++);
    }
}
