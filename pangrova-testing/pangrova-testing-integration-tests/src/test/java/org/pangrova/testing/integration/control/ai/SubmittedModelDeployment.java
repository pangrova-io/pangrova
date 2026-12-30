package org.pangrova.testing.integration.control.ai;

import org.pangrova.common.crypto.Sha256Digests;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.UUID;

/** Public identity only: the original Native graph and the live model grant must select the same deployment. */
public record SubmittedModelDeployment(String name, UUID incarnation, int version, String deployment, String signature) {
    public SubmittedModelDeployment {
        if (name.isBlank() || incarnation.equals(new UUID(0, 0)) || version < 0 || deployment.isBlank()
                || !Sha256Digests.isSha256Hex(signature) || signature.equals("0".repeat(64))) {
            throw new IllegalArgumentException("Invalid exact model deployment");
        }
    }

    public static SubmittedModelDeployment read(DataInputStream in) throws IOException {
        return new SubmittedModelDeployment(in.readUTF(), UUID.fromString(in.readUTF()), in.readInt(),
                in.readUTF(), in.readUTF());
    }

    public String requireCurrent(SubmittedModelDeployment authorized) {
        if (!equals(authorized)) {
            throw new AssertionError("Original Native model differs from the current authorized MetaServer deployment");
        }
        return signature;
    }
}
