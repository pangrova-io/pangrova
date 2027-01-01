package org.pangrova.connector.api.commit;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Exact physical CDC projection of a write. The journal must also reconstruct and verify the full write. */
@Internal
public final class CdcWriteTranscript {
    static final byte[] DOMAIN = "PANGROVA-CDC-WRITE-V9\0".getBytes(StandardCharsets.US_ASCII);
    private static final int DIGEST_BYTES = 32;
    private static final int MAX_BYTES = 48 * 1024;
    private static final int MAX_ITEMS = 128;
    private static final int MAX_TEXT = 1024;
    private static final int NANOS = 1_000_000_000;

    private CdcWriteTranscript() {}

    /** Decode only after the exact protected write fingerprint matches this transcript. */
    public static CdcSourceCommitIdentity decode(byte[] bytes, String fingerprint) throws IOException {
        if (bytes.length > MAX_BYTES || !Sha256Digests.sha256Hex(bytes).equals(fingerprint)) {
            throw new IOException("Invalid CDC write fingerprint");
        }
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            if (!Arrays.equals(in.readNBytes(DOMAIN.length), DOMAIN)) throw new IOException("Invalid CDC transcript");
            in.skipNBytes(DIGEST_BYTES);
            var fence = new CdcSourceCommitIdentity.PublicationFence(in.readLong(), in.readLong());
            String stream = text(in);
            String checkpoint = text(in);
            var ranges = new ArrayList<OffsetRange>();
            int count = count(in);
            for (int i = 0; i < count; i++) {
                ranges.add(new OffsetRange(text(in), in.readInt(), in.readLong(), in.readLong()));
            }
            var physical = new CdcSourceIncarnation(text(in), text(in));
            if (!in.readBoolean()) throw new IOException("Missing staged CDC evidence");
            var evidence = events(in, ranges);
            var policy = in.readBoolean() ? Optional.of(watermark(in)) : Optional.<CdcWatermarkPolicy>empty();
            if (in.available() != 0) throw new IOException("Trailing CDC observation bytes");
            return new CdcSourceCommitIdentity(stream, checkpoint, ranges, Optional.of(evidence), policy,
                    Optional.of(physical), Optional.of(fence));
        } catch (IllegalArgumentException | java.time.DateTimeException invalid) {
            throw new IOException("Invalid CDC projection", invalid);
        }
    }

    private static CdcCommitEventTimeEvidence events(DataInputStream in, List<OffsetRange> ranges)
            throws IOException {
        String format = text(in);
        var events = new ArrayList<CdcCommitEventTimeEvidence.RangeEvidence>();
        for (var range : ranges) {
            long consumed = in.readLong();
            long controls = in.readLong();
            long decoded = in.readLong();
            long missing = in.readLong();
            boolean timed = in.readBoolean();
            events.add(new CdcCommitEventTimeEvidence.RangeEvidence(range, consumed, controls, decoded, missing,
                    timed ? Optional.of(instant(in)) : Optional.empty(),
                    timed ? Optional.of(instant(in)) : Optional.empty()));
        }
        return new CdcCommitEventTimeEvidence(format, events);
    }

    private static CdcWatermarkPolicy watermark(DataInputStream in) throws IOException {
        var id = UUID.fromString(text(in));
        var bound = Duration.ofSeconds(in.readLong(), nanos(in));
        String provider = text(in);
        String incarnation = text(in);
        var extents = new ArrayList<CdcSourceInventory.PartitionExtent>();
        int count = count(in);
        for (int i = 0; i < count; i++) {
            extents.add(new CdcSourceInventory.PartitionExtent(text(in), in.readInt(), in.readLong(), in.readLong()));
        }
        return new CdcWatermarkPolicy(id, bound, new CdcSourceInventory(provider, incarnation, extents));
    }

    private static Instant instant(DataInputStream in) throws IOException {
        return Instant.ofEpochSecond(in.readLong(), nanos(in));
    }

    private static int nanos(DataInputStream in) throws IOException {
        int value = in.readInt();
        if (value < 0 || value >= NANOS) throw new IOException("Invalid nanosecond field");
        return value;
    }

    private static String text(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length <= 0 || length > Math.min(in.available(), MAX_TEXT)) throw new IOException("Invalid CDC field");
        return new String(in.readNBytes(length), StandardCharsets.UTF_8);
    }

    private static int count(DataInputStream in) throws IOException {
        int count = in.readInt();
        if (count <= 0 || count > MAX_ITEMS) throw new IOException("Invalid CDC item count");
        return count;
    }
}
