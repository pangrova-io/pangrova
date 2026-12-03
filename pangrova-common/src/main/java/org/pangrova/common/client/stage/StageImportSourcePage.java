package org.pangrova.common.client.stage;

import org.pangrova.common.enums.StageImportState;
import org.pangrova.common.enums.StageImportSourcePhase;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.pangrova.common.enums.StageDiscoveryFailureCode;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** One bounded live source page and its consistent observed job status. */
public record StageImportSourcePage(
        @JsonProperty("status") StageImportStatus status,
        @JsonProperty("offset") int offset,
        @JsonProperty("nextOffset") Integer nextOffset,
        @JsonProperty("sources") List<StageImportSource> sources) {
    public static final int DEFAULT_PAGE_SIZE = 64;
    public static final int MAX_PAGE_SIZE = 128;

    public StageImportSourcePage {
        Objects.requireNonNull(status, "Stage job status");
        Objects.requireNonNull(sources, "Stage sources");
        requireBounds(status, offset, sources.size());
        sources = List.copyOf(sources);
        requireBounds(status, offset, sources.size());
        requireContinuation(status, offset, nextOffset, sources.size());
        requireEvidence(status, offset, sources);
        requireRejection(status, offset, sources);
    }

    /** Immutable positive source evidence for this bounded page. */
    @Override
    public List<StageImportSource> sources() {
        return List.copyOf(sources);
    }

    private static void requireBounds(StageImportStatus status, int offset, int size) {
        int remaining = status.requestedSources() - offset;
        if (offset < 0 || remaining < 0 || size > MAX_PAGE_SIZE || size > remaining
                || (size == 0 && remaining != 0)) {
            throw StageImportWire.invalid();
        }
    }

    private static void requireContinuation(StageImportStatus status, int offset, Integer next, int size) {
        int end = offset + size;
        Integer expected = end < status.requestedSources() ? end : null;
        if (!Objects.equals(next, expected)) throw StageImportWire.invalid();
    }

    private static void requireEvidence(StageImportStatus status, int offset, List<StageImportSource> sources) {
        boolean published = status.state() == StageImportState.PUBLISHED;
        String previous = null;
        int discovered = 0;
        for (int i = 0; i < sources.size(); i++) {
            var source = sources.get(i);
            if (source.ordinal() != offset + i || (source.phase() == StageImportSourcePhase.PUBLISHED) != published
                    || (previous != null && previous.compareTo(source.relativePath()) >= 0)) {
                throw StageImportWire.invalid();
            }
            previous = source.relativePath();
            if (source.phase() != StageImportSourcePhase.DISCOVERY_PENDING) discovered++;
        }
        if (discovered > status.discoveredSources()
                || status.discoveredSources() > discovered + status.requestedSources() - sources.size()) {
            throw StageImportWire.invalid();
        }
    }

    private static void requireRejection(StageImportStatus status, int offset, List<StageImportSource> sources) {
        boolean rejected = StageDiscoveryFailureCode.matches(status.failureCode());
        if (rejected && (status.state() != StageImportState.FAILED || status.manifestSha256() != null)) {
            throw StageImportWire.invalid();
        }
        int observed = 0;
        for (StageImportSource source : sources) {
            if (source.discoveryFailureCode() != null) {
                if (!rejected || !source.discoveryFailureCode().name().equals(status.failureCode())
                        || ++observed > 1) {
                    throw StageImportWire.invalid();
                }
            }
        }
        if (rejected && offset == 0 && sources.size() == status.requestedSources() && observed != 1) {
            throw StageImportWire.invalid();
        }
    }

    /** Decodes one bounded public page, preserving the server's live observation boundary. */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static StageImportSourcePage fromWire(Map<String, Object> fields) {
        if (fields == null || !(fields.get("sources") instanceof List<?> raw) || raw.size() > MAX_PAGE_SIZE) {
            throw StageImportWire.invalid();
        }
        var status = StageImportStatus.fromWire(StageImportWire.object(fields.get("status")));
        var sources = new ArrayList<StageImportSource>(raw.size());
        for (Object source : raw) {
            sources.add(StageImportSource.fromWire(StageImportWire.object(source)));
        }
        return new StageImportSourcePage(status, StageImportWire.exactInt(fields.get("offset")),
                StageImportWire.optionalInt(fields.get("nextOffset")), sources);
    }
}
