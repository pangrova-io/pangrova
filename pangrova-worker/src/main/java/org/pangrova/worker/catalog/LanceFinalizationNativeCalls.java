package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.LanceCompactionIndexCandidate;

import java.util.Objects;

/** Private JNI representation; never an admission token, HTTP contract, or durable join proof. */
final class LanceFinalizationNativeCalls {
    private static final int MAX_OBJECT_PATH_BYTES = 2048;

    private LanceFinalizationNativeCalls() {}

    record FrozenOutput(String path, long bytes, byte[] sha256) {
        FrozenOutput {
            requireObject(path, bytes);
            sha256 = digest(sha256);
        }

        @Override public byte[] sha256() { return sha256.clone(); }
    }

    record IndexedInventory(byte[] successor, int fieldId, int indexFiles) {
        IndexedInventory {
            successor = successor.clone();
            if (successor.length != 16 || fieldId < 0 || indexFiles <= 0
                    || indexFiles > LanceCompactionIndexCandidate.MAX_FILES) {
                throw new IllegalArgumentException("Invalid original Native BTree file roster");
            }
        }

        @Override public byte[] successor() { return successor.clone(); }
    }

    record Member(String path, long bytes) {
        Member {
            requireObject(path, bytes);
        }
    }

    record Observation(long version, long rows, byte[] originalManifest, byte[] schema, byte[] manifest,
            byte[] transaction, Member[] retained, Member[] generated) {
        Observation {
            if (version <= 0 || rows < 0 || generated.length == 0) {
                throw new IllegalArgumentException("Invalid original Lance Native observation");
            }
            originalManifest = digest(originalManifest);
            schema = digest(schema);
            manifest = digest(manifest);
            transaction = digest(transaction);
            retained = retained.clone();
            generated = generated.clone();
            for (var member : retained) Objects.requireNonNull(member);
            for (var member : generated) Objects.requireNonNull(member);
        }

        @Override public byte[] originalManifest() { return originalManifest.clone(); }
        @Override public byte[] schema() { return schema.clone(); }
        @Override public byte[] manifest() { return manifest.clone(); }
        @Override public byte[] transaction() { return transaction.clone(); }
        @Override public Member[] retained() { return retained.clone(); }
        @Override public Member[] generated() { return generated.clone(); }
    }

    private static byte[] digest(byte[] value) {
        if (value.length != 32) throw new IllegalArgumentException("Expected original Native SHA-256");
        return value.clone();
    }

    private static void requireObject(String path, long bytes) {
        if (path.isEmpty() || path.length() > MAX_OBJECT_PATH_BYTES || bytes <= 0) {
            throw new IllegalArgumentException("Expected bounded original Native metadata");
        }
    }

    static native long open(byte[] accepted, byte[][] retained, byte[] complete, byte[] storage,
            long[] options, long deadline, long readBytes, boolean observer, byte[] recordedBTree);

    static native void begin(long handle, byte[] plan);

    static native void reopen(long handle, byte[] plan, byte[] task, byte[] inventory, long ordinal,
            long inputFiles, long inputBytes, long rows, byte[] attempt, byte[][] retained, int outputFiles,
            long outputBytes);

    static native void freeze(long handle, byte[] intent, byte[] transaction, long timestamp);

    static native IndexedInventory freezeIndexed(long handle, byte[] intent, byte[] transaction, long timestamp,
            byte[] trustedSpillDirectory, int outputFiles, long outputBytes);

    static native FrozenOutput output(long handle, int index);

    static native void read(long handle, int index, long offset, byte[] range);

    static native void bindRecoveredReadExtents(long handle, long[] extents);

    static native void beginProviderRead(long handle, long bytes);

    static native void finishProviderRead(long handle, long bytes);

    static native void abortProviderRead(long handle);

    static native Observation observe(long handle, byte[] intent, byte[] transaction, long timestamp,
            byte[][] finalObjects, int retainedLimit, int generatedCount);

    static native void cancel(long handle);

    /** Successful SDK and provider join; local accounting only, not a durable task outcome. */
    static native long[] close(long handle);
}
