package org.pangrova.common.file;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StageSourceSelectionMode;
import org.pangrova.common.json.CanonicalJsonMapper;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** One exact logical Stage selection contract shared by the server, persistence and clients. */
public record StageSourceSelection(
        @JsonProperty("mode") StageSourceSelectionMode mode,
        @JsonProperty("sources") List<Source> sources) {
    public static final int MAX_SOURCES = 4096;
    private static final Set<String> SELECTION_FIELDS = Set.of("mode", "sources");
    private static final Set<String> SOURCE_FIELDS = Set.of("relativePath", "immutableVersionId", "sizeBytes");


    /** Current discovery has neither expectation; exact selection has both immutable version and byte size. */
    @JsonInclude(JsonInclude.Include.ALWAYS)
    public record Source(
            @JsonProperty("relativePath") String relativePath,
            @JsonProperty("immutableVersionId") String immutableVersionId,
            @JsonProperty("sizeBytes") Long sizeBytes) {
        public Source {
            RelativeObjectPath.require(relativePath);
            if ((immutableVersionId == null) != (sizeBytes == null)) throw invalid();
            if (immutableVersionId != null
                    && (!RelativeObjectPath.validIdentityText(immutableVersionId)
                    || immutableVersionId.equals("null") || sizeBytes < 0)) {
                throw invalid();
            }
        }
    }

    public StageSourceSelection {
        Objects.requireNonNull(mode, "Stage selection mode");
        requireBounds(sources);
        sources = List.copyOf(sources);
        requireBounds(sources);
        boolean exact = mode == StageSourceSelectionMode.EXPECTED_EXACT;
        boolean canonical = true;
        String previous = null;
        for (Source source : sources) {
            if (exact != (source.immutableVersionId() != null)) throw invalid();
            if (previous != null) {
                int comparison = previous.compareTo(source.relativePath());
                if (comparison == 0) throw invalid();
                if (comparison > 0) canonical = false;
            }
            previous = source.relativePath();
        }
        if (!canonical) {
            var sorted = new ArrayList<>(sources);
            sorted.sort(Comparator.comparing(Source::relativePath));
            for (int index = 1; index < sorted.size(); index++) {
                if (sorted.get(index - 1).relativePath().equals(sorted.get(index).relativePath())) throw invalid();
            }
            sources = List.copyOf(sorted);
        }
    }

    /** Immutable canonical source expectations. */
    @Override
    public List<Source> sources() {
        return List.copyOf(sources);
    }

    /** Selects explicit logical names for current-version discovery, with no caller version assertion. */
    public static StageSourceSelection discoverCurrent(List<String> paths) {
        requireBounds(paths);
        return new StageSourceSelection(StageSourceSelectionMode.DISCOVER_CURRENT,
                paths.stream().map(path -> new Source(path, null, null)).toList());
    }

    /** Requires every source to match its caller-observed immutable version and byte size. */
    public static StageSourceSelection expectedExact(List<Source> sources) {
        return new StageSourceSelection(StageSourceSelectionMode.EXPECTED_EXACT, sources);
    }

    /** SHA-256 of compact UTF-8 intake JSON in contract field order, including null expectations. */
    @JsonIgnore
    public String intakeSha256() {
        var document = new LinkedHashMap<String, Object>();
        document.put("mode", mode.name());
        document.put("sources", sources.stream().map(source -> {
            var member = new LinkedHashMap<String, Object>();
            member.put("relativePath", source.relativePath());
            member.put("immutableVersionId", source.immutableVersionId());
            member.put("sizeBytes", source.sizeBytes());
            return member;
        }).toList());
        return Sha256Digests.sha256Hex(CanonicalJsonMapper.writeValueAsStringUnchecked(document));
    }

    /** Canonical logical names, derived from the same typed source authority. */
    @JsonIgnore
    public List<String> relativePaths() {
        return sources.stream().map(Source::relativePath).toList();
    }

    /** Finds one exact requested source in the canonical order. */
    @JsonIgnore
    public Source requireSource(String relativePath) {
        RelativeObjectPath.require(relativePath);
        int low = 0;
        int high = sources.size() - 1;
        while (low <= high) {
            int middle = (low + high) >>> 1;
            Source source = sources.get(middle);
            int comparison = source.relativePath().compareTo(relativePath);
            if (comparison == 0) return source;
            if (comparison < 0) {
                low = middle + 1;
            } else {
                high = middle - 1;
            }
        }
        throw invalid();
    }

    /** Reads only the canonical typed wire shape, without scalar coercion or legacy aliases. */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static StageSourceSelection fromWire(Map<String, Object> fields) {
        if (fields == null || !fields.keySet().equals(SELECTION_FIELDS)
                || !(fields.get("mode") instanceof String mode) || !(fields.get("sources") instanceof List<?> raw)) {
            throw invalid();
        }
        requireBounds(raw);
        var sources = new ArrayList<Source>(raw.size());
        for (Object value : raw) sources.add(source(value));
        return new StageSourceSelection(StageSourceSelectionMode.valueOf(mode), sources);
    }

    private static Source source(Object value) {
        if (!(value instanceof Map<?, ?> fields) || !fields.keySet().equals(SOURCE_FIELDS)
                || !(fields.get("relativePath") instanceof String path)) {
            throw invalid();
        }
        Object version = fields.get("immutableVersionId");
        Object size = fields.get("sizeBytes");
        if (version != null && !(version instanceof String)) throw invalid();
        Long sizeBytes = optionalExactLong(size);
        return new Source(path, (String) version, sizeBytes);
    }

    private static Long optionalExactLong(Object value) {
        if (value == null) return null;
        if (value instanceof Integer integer) return integer.longValue();
        if (value instanceof Long integer) return integer;
        throw invalid();
    }

    private static void requireBounds(List<?> sources) {
        if (sources == null || sources.isEmpty() || sources.size() > MAX_SOURCES) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid Stage source selection");
    }
}
