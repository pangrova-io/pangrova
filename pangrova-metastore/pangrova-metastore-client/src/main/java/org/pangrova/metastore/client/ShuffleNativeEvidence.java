package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.RemoteShuffleAdmission;
import org.pangrova.protocol.catalog.RemoteShuffleSources;

import java.io.IOException;
import java.nio.ByteBuffer;

/** Consumes the authenticated source evidence for one Worker attempt, including stages with no local splits. */
final class ShuffleNativeEvidence {
    private static final int MULTIPLE = 0x50534d31; // PSM1

    private ShuffleNativeEvidence() {}

    static void require(ByteString approval, String workerId, ByteString evidence) throws IOException {
        var selected = RemoteShuffleAdmission.nativeSources(approval);
        if (!selected.workerId().equals(workerId) || evidence.isEmpty() || evidence.size() > 64 * 1024) throw denied();
        var sources = selected.inputs();
        if (sources.size() == 1) {
            requireOriginal(sources.get(0), evidence);
            return;
        }
        ByteBuffer frames = evidence.asReadOnlyByteBuffer();
        if (frames.remaining() < Integer.BYTES + 1 || frames.getInt() != MULTIPLE
                || Byte.toUnsignedInt(frames.get()) != sources.size()) throw denied();
        var roots = new java.util.HashSet<String>();
        for (var source : sources) {
            if (frames.remaining() < Integer.BYTES) throw denied();
            int size = frames.getInt();
            if (size <= 0 || size > frames.remaining()) throw denied();
            if (!roots.add(requireOriginal(source, ByteString.copyFrom(frames, size)))) throw denied();
        }
        if (frames.hasRemaining()) throw denied();
    }

    private static String requireOriginal(RemoteShuffleSources.Source expected, ByteString raw) throws IOException {
        var source = MaterializationNativeInputEvidence.decode(raw);
        if (!source.uuid().equals(expected.uuid()) || source.snapshot() != expected.snapshot()
                || !source.head().equals(expected.head())
                || !source.membershipSha256().equals(expected.membership())) throw denied();
        return source.root();
    }

    private static IOException denied() {
        return new IOException("Remote Shuffle evidence does not match the selected source set");
    }
}
