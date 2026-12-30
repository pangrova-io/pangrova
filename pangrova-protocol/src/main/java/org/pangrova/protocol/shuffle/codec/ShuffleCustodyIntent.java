package org.pangrova.protocol.shuffle.codec;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ShuffleCustodyRoute;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** Sole canonical envelope for the two role-specific Shuffle custody commands. */
@Internal
public final class ShuffleCustodyIntent {
    private static final String INTENT = "PANGROVA-META-SHUFFLE-REGISTRATION-V1\0";

    private ShuffleCustodyIntent() {}

    public static void text(DataOutputStream out, String text) throws IOException {
        framed(out, text.getBytes(StandardCharsets.UTF_8));
    }

    public static void framed(DataOutputStream out, byte[] value) throws IOException {
        if (value.length > 65535) {
            throw new IllegalArgumentException("shuffle custody field too large");
        }
        out.writeShort(value.length);
        out.write(value);
    }

    private static void position(DataOutputStream out, ReadRoute value) throws IOException {
        framed(out, value.getClusterIncarnation().toByteArray());
        framed(out, value.getGroupId().toByteArray());
        framed(out, value.getScopeId().toByteArray());
        out.writeLong(value.getOwnerEpoch());
        out.writeLong(value.getDirectoryRevision());
        out.writeLong(value.getAuthorityEpoch());
    }

    public static void prefix(DataOutputStream out, ShuffleCustodyRoute auth, byte[] operation)
            throws IOException {
        out.writeBytes(INTENT);
        position(out, auth.getCustody());
        position(out, auth.getExecution());
        text(out, auth.getActorId());
        text(out, auth.getProcessIncarnation());
        out.writeLong(auth.getEnrollmentRevision());
        out.write(auth.getNamespaceSha256().toByteArray());
        out.writeLong(auth.getAbsoluteDeadline().getEpochSecond());
        out.writeInt(auth.getAbsoluteDeadline().getNano());
        out.write(operation);
    }
}
