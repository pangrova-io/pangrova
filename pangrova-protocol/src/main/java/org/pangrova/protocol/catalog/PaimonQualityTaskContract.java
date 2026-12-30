package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.List;

/** A quality read has its own sealed predicate/result shape and immutable original child hold. */
public final class PaimonQualityTaskContract {
    public static final ByteString MARKER = ByteString.copyFrom(new byte[]{(byte)255,'P','Q','R'});
    private PaimonQualityTaskContract() {}

    public static List<DataSplit> requireSplits(TaskRequest task, int purpose, String expressionSha256) {
        return PaimonReadTaskContract.requireQualitySplits(task, purpose, expressionSha256);
    }

    public static ByteString prefix(TaskRequest task, int purpose, String expressionSha256,
            ByteString exactIntent, long revision, String pinSha256) {
        if (purpose != 1 && purpose != 2 || exactIntent.isEmpty() || exactIntent.size() > 2048
                || revision <= 0 || !Sha256Digests.isSha256Hex(pinSha256)
                || !Sha256Digests.isSha256Hex(expressionSha256)
                || pinSha256.equals("0".repeat(64))) throw denied();
        var header = ByteBuffer.allocate(4+1+32+4+exactIntent.size()+8+32);
        header.put(MARKER.toByteArray()).put((byte)purpose).put(HexFormat.of().parseHex(expressionSha256));
        header.putInt(exactIntent.size()).put(exactIntent.toByteArray()).putLong(revision)
                .put(HexFormat.of().parseHex(pinSha256));
        return ByteString.copyFrom(header.array()).concat(PaimonReadTaskContract.qualityPrefix(task,purpose,expressionSha256));
    }

    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        if (!approval.startsWith(MARKER) || approval.size()>SubmitTaskRequest.MAX_READ_APPROVAL_BYTES) throw denied();
        var b = approval.asReadOnlyByteBuffer();
        if (b.remaining() < 4+1+32+4+8+32) throw denied();
        b.position(4);
        int purpose=Byte.toUnsignedInt(b.get());
        byte[] expression=new byte[32]; b.get(expression);
        int length=b.getInt();
        if(length<=0||length>2048||b.remaining()<=length+8+32) throw denied();
        byte[] original=new byte[length];b.get(original);
        long revision=b.getLong();byte[] pin=new byte[32];b.get(pin);
        var expected=prefix(task,purpose,HexFormat.of().formatHex(expression),ByteString.copyFrom(original),
                revision,HexFormat.of().formatHex(pin));
        if (!approval.startsWith(expected)||approval.size()==expected.size()) throw denied();
        return CanonicalTaskAdmissionSeals.create(task);
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected the exact original Paimon quality child and physical plan");
    }
}
