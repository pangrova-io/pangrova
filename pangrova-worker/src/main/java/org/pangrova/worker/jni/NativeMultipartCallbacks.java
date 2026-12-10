package org.pangrova.worker.jni;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.MeasuredReadback;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.execution.GenerationMultipart.State;
import org.pangrova.generation.api.execution.GenerationMultipartExchange;
import org.pangrova.generation.api.execution.GenerationMultipartRequest;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Objects;

/** Exact, task-local JVM callback target retained only by its Native owner. */
@Internal
public final class NativeMultipartCallbacks {
    private static final int MAX_TARGET_BYTES = 8192;
    private static final int MAX_RECEIPT_BYTES = 1024;
    private final GenerationMultipartExchange control;

    public NativeMultipartCallbacks(GenerationMultipartExchange control) {
        this.control = Objects.requireNonNull(control);
    }

    /** Retains the exact prepared Native draft before any provider operation. */
    public Snapshot reserve(int ordinal, byte[] target, byte[] sha256, long sizeBytes) {
        String prepared = text(target, MAX_TARGET_BYTES);
        var original = control.exchange(new GenerationMultipartRequest.Reserve(
                new Draft(ordinal, digest(sha256), sizeBytes), prepared));
        if (!original.targetUri().equals(prepared)) {
            throw new IllegalStateException("Native multipart target differs from its original allocation");
        }
        return snapshot(original);
    }

    public Snapshot load(int ordinal) {
        return snapshot(control.exchange(new GenerationMultipartRequest.Load(ordinal)));
    }

    public void beginInitiation(int ordinal) {
        control.exchange(new GenerationMultipartRequest.BeginInitiation(ordinal));
    }

    public void recordUpload(int ordinal, byte[] upload) {
        control.exchange(new GenerationMultipartRequest.RecordUpload(ordinal, text(upload, MAX_RECEIPT_BYTES)));
    }

    public void beginPart(int ordinal, int number) {
        control.exchange(new GenerationMultipartRequest.BeginPart(ordinal, number));
    }

    public void recordPart(int ordinal, byte[] upload, int number, long size, byte[] etag) {
        control.exchange(new GenerationMultipartRequest.RecordPart(ordinal, text(upload, MAX_RECEIPT_BYTES),
                new Part(number, size, text(etag, MAX_RECEIPT_BYTES))));
    }

    public PartReceipt[] partsAfter(int ordinal, int afterPart) {
        return control.exchange(new GenerationMultipartRequest.PartsAfter(ordinal, afterPart)).stream()
                .map(part -> new PartReceipt(part.number(), part.sizeBytes(), bytes(part.etag())))
                .toArray(PartReceipt[]::new);
    }

    public void beginCompletion(int ordinal) {
        control.exchange(new GenerationMultipartRequest.BeginCompletion(ordinal));
    }

    public void recordCompletion(int ordinal, byte[] upload, byte[] version, byte[] etag) {
        control.exchange(new GenerationMultipartRequest.RecordCompletion(ordinal, text(upload, MAX_RECEIPT_BYTES),
                new Completion(text(version, MAX_RECEIPT_BYTES), text(etag, MAX_RECEIPT_BYTES))));
    }

    public void recordVerified(int ordinal, byte[] provider, byte[] target, byte[] version, long size, byte[] sha256) {
        control.exchange(new GenerationMultipartRequest.RecordVerified(ordinal,
                new MeasuredReadback(StorageType.valueOf(text(provider, MAX_RECEIPT_BYTES)),
                        text(target, MAX_TARGET_BYTES), text(version, MAX_RECEIPT_BYTES), size, digest(sha256))));
    }

    public void beginAbort(int ordinal) {
        control.exchange(new GenerationMultipartRequest.BeginAbort(ordinal));
    }

    public void recordAbort(int ordinal, byte[] upload) {
        control.exchange(new GenerationMultipartRequest.RecordAbort(ordinal, text(upload, MAX_RECEIPT_BYTES)));
    }

    /** Internal JNI immutable snapshot. Empty fields explicitly mean unavailable original evidence. */
    @Internal
    public record Snapshot(byte[] target, long size, byte[] sha256, byte[] phase,
            byte[] upload, int acknowledgedParts, byte[] version, byte[] completionEtag,
            byte[] verifiedProvider, byte[] verifiedSha256) {
        public Snapshot {
            target = target.clone();
            sha256 = sha256.clone();
            phase = phase.clone();
            upload = upload.clone();
            version = version.clone();
            completionEtag = completionEtag.clone();
            verifiedProvider = verifiedProvider.clone();
            verifiedSha256 = verifiedSha256.clone();
        }

        @Override public byte[] target() { return target.clone(); }
        @Override public byte[] sha256() { return sha256.clone(); }
        @Override public byte[] phase() { return phase.clone(); }
        @Override public byte[] upload() { return upload.clone(); }
        @Override public byte[] version() { return version.clone(); }
        @Override public byte[] completionEtag() { return completionEtag.clone(); }
        @Override public byte[] verifiedProvider() { return verifiedProvider.clone(); }
        @Override public byte[] verifiedSha256() { return verifiedSha256.clone(); }
    }

    @Internal
    public record PartReceipt(int number, long size, byte[] etag) {
        public PartReceipt {
            etag = etag.clone();
        }

        @Override public byte[] etag() { return etag.clone(); }
    }

    private static Snapshot snapshot(State state) {
        var completion = state.completion();
        var verified = state.verification();
        return new Snapshot(bytes(state.targetUri()), state.draft().sizeBytes(),
                HexFormat.of().parseHex(state.draft().sha256()),
                bytes(state.phase().name()), bytes(state.uploadId().orElse("")), state.acknowledgedParts(),
                bytes(completion.map(Completion::versionId).orElse("")),
                bytes(completion.map(Completion::etag).orElse("")),
                bytes(verified.map(value -> value.revision().provider().name()).orElse("")),
                verified.map(value -> HexFormat.of().parseHex(value.observedSha256())).orElseGet(() -> new byte[0]));
    }

    private static byte[] bytes(String value) { return value.getBytes(StandardCharsets.UTF_8); }

    private static String digest(byte[] original) {
        if (original == null || original.length != 32) {
            throw new IllegalArgumentException("Multipart Native digest must contain SHA-256 bytes");
        }
        return HexFormat.of().formatHex(original);
    }

    private static String text(byte[] original, int maximum) {
        if (original == null || original.length == 0 || original.length > maximum) {
            throw new IllegalArgumentException("Multipart Native metadata is outside its exact bound");
        }
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(original)).toString();
        } catch (CharacterCodingException invalid) {
            throw new IllegalArgumentException("Multipart Native metadata is not canonical UTF-8", invalid);
        }
    }
}
