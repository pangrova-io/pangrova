package org.pangrova.coordinator.feature;

import org.pangrova.file.api.access.StageObjectRetention.Window;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/** Bounded coalescing for one already-authorized immutable Dataset media member. */
public final class DatasetExternalMediaWindowBatch {
    public static final int MAX_WINDOWS = 32;
    public static final int MAX_RESPONSE_BYTES = 256 * 1024;
    private static final Pattern REQUEST_ID = Pattern.compile("[a-zA-Z0-9_.-]{1,80}");

    private DatasetExternalMediaWindowBatch() {}

    /** A caller-scoped label and absolute original-object interval. */
    public record Request(String requestId, Window window) {
        public Request {
            if (requestId == null || !REQUEST_ID.matcher(requestId).matches()) {
                throw new IllegalArgumentException("Invalid Dataset media window request ID");
            }
            Objects.requireNonNull(window);
            if (window.offset() > Long.MAX_VALUE - window.length()) {
                throw new IllegalArgumentException("Dataset media batch window exceeds the address range");
            }
        }
    }

    /** One exact worker-read slice; transport exposes no storage coordinates. */
    public record Part(String requestId, long offset, int length, byte[] data, String windowSha256, String status) {
        public Part {
            if (length != data.length || !"complete".equals(status)) {
                throw new IllegalArgumentException("Dataset media receipt must be complete");
            }
            data = data.clone();
        }

        @Override public byte[] data() { return data.clone(); }
    }

    /** Routes one exact interval through its original sealed Dataset member. */
    public record SelectedRequest(String memberId, Request request) {
        public SelectedRequest {
            if (memberId == null || memberId.isBlank()
                    || memberId.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 128) {
                throw new IllegalArgumentException("Invalid external Dataset member identity");
            }
            Objects.requireNonNull(request);
        }
    }

    /** Correlates a reply with its verified original Dataset member. */
    public record SelectedPart(String memberId, Part part) {}

    /** Shares one batch budget across all selected members before any Worker admission. */
    public static List<SelectedRequest> validatedSelection(List<SelectedRequest> requests) {
        List<SelectedRequest> copy = List.copyOf(requests);
        validated(copy.stream().map(SelectedRequest::request).toList());
        return copy;
    }

    record ReadGroup(Window window, List<Request> original) {
        ReadGroup {
            original = List.copyOf(original);
        }
    }

    /** Validates reply work before admitting any Worker read. */
    public static List<Request> validated(List<Request> requests) {
        List<Request> copy = List.copyOf(requests);
        if (copy.isEmpty() || copy.size() > MAX_WINDOWS) {
            throw new IllegalArgumentException("Dataset media batch window count exceeds its bound");
        }
        var ids = new HashSet<String>();
        int replyBytes = 0;
        for (Request request : copy) {
            if (!ids.add(request.requestId())) {
                throw new IllegalArgumentException("Duplicate Dataset media window request ID");
            }
            // Overlapping requested bytes are counted again in the actual reply.
            replyBytes += request.window().length();
            if (replyBytes > MAX_RESPONSE_BYTES) {
                throw new IllegalArgumentException("Dataset media batch response exceeds its byte budget");
            }
        }
        return copy;
    }

    static List<ReadGroup> forMember(List<Request> requests, long memberOffset, long memberLength) {
        var selected = validated(requests);
        for (Request request : selected) {
            Window window = request.window();
            if (window.offset() < memberOffset || window.offset() - memberOffset > memberLength
                    || window.length() > memberLength - (window.offset() - memberOffset)) {
                throw new IllegalArgumentException("Dataset media batch crosses the admitted member interval");
            }
        }

        var byOffset = selected.stream().sorted(Comparator.comparingLong(request -> request.window().offset()))
                .toList();
        var groups = new ArrayList<ReadGroup>();
        var adjacent = new ArrayList<Request>();
        long start = 0;
        long end = 0;
        for (Request request : byOffset) {
            Window window = request.window();
            long windowEnd = window.offset() + window.length();
            if (!adjacent.isEmpty() && (window.offset() > end || Math.max(end, windowEnd) - start > Window.MAX_BYTES)) {
                groups.add(group(start, end, adjacent));
                adjacent.clear();
            }
            if (adjacent.isEmpty()) {
                start = window.offset();
                end = windowEnd;
            } else {
                end = Math.max(end, windowEnd);
            }
            adjacent.add(request);
        }
        groups.add(group(start, end, adjacent));
        return List.copyOf(groups);
    }

    private static ReadGroup group(long start, long end, List<Request> matched) {
        return new ReadGroup(new Window(start, Math.toIntExact(end - start)), matched);
    }
}
