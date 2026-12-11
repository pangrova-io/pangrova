package org.pangrova.connector.paimon;

import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.util.Base64;

/** Immutable private MOW stage reference includes the executed SDK logical row proof. */
final class PaimonMowStageReceipt {
    private static final String PREFIX = "PMR1";

    private PaimonMowStageReceipt() {}

    record Decoded(byte[] wire, PaimonFixedPrimaryKeyCompaction.LogicalRows logicalRows) {
        Decoded { wire = wire.clone(); }
        @Override public byte[] wire() { return wire.clone(); }
    }

    static String encode(PaimonCompactionStageMessage.Encoded message) {
        var logical = message.mow().orElseThrow().logicalRows();
        return PREFIX + ":" + logical.count() + ":" + logical.digest() + ":"
                + Base64.getEncoder().encodeToString(message.wire());
    }

    static Decoded decode(String reference, int byteLimit) throws IOException {
        if (reference.length() > byteLimit) throw new IOException("MOW receipt exceeds admitted reference bytes");
        var fields = reference.split(":", 4);
        if (fields.length != 4 || !PREFIX.equals(fields[0])) throw new IOException("Expected MOW stage receipt");
        try {
            long count = Long.parseLong(fields[1]);
            if (count < 0 || !Long.toString(count).equals(fields[1])) {
                throw new IOException("Invalid MOW executed logical row count");
            }
            Sha256Digests.requireSha256(fields[2], "MOW logical row digest");
            byte[] wire = Base64.getDecoder().decode(fields[3]);
            if (wire.length == 0 || !Base64.getEncoder().encodeToString(wire).equals(fields[3])) {
                throw new IOException("MOW receipt SDK wire is not canonical");
            }
            return new Decoded(wire, new PaimonFixedPrimaryKeyCompaction.LogicalRows(count, fields[2]));
        } catch (IllegalArgumentException failure) {
            throw new IOException("Invalid MOW executed receipt", failure);
        }
    }
}
