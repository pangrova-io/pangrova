// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;

/** Independent reader for the small, actual C++ v3 golden fixture. */
public final class InputWitnessGolden {
    private static final int GOLDEN_FILE_BYTES = 156;
    private static final float NEGATIVE_VECTOR_COMPONENT = -2;

    private InputWitnessGolden() {}

    /**
     * Checks the exact structure and witness digests of the independent v3 fixture.
     *
     * @param args path to the actual native-created golden wire file
     * @throws Exception if the fixture cannot be loaded or verified
     */
    public static void main(String[] args) throws Exception {
        byte[] bytes = Files.readAllBytes(Path.of(args[0]));
        ByteBuffer source = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        require(bytes.length == GOLDEN_FILE_BYTES, "Exact witness file length");
        byte[] magic = new byte[8];
        source.get(magic);
        require(Arrays.equals(magic, "PGGENV03".getBytes(java.nio.charset.StandardCharsets.US_ASCII)), "v3 magic");
        require(source.getInt() == 3 && source.getInt() == 1 && source.getInt() == 2
                && source.getInt() == 1 && source.getLong() == 3, "Exact original vector header");
        require(source.get() == 5, "Independent validity bitmap");
        for (float expected : new float[]{1, NEGATIVE_VECTOR_COMPONENT, 0, 0, 3, 4}) {
            require(Float.floatToRawIntBits(source.getFloat()) == Float.floatToRawIntBits(expected), "Vector bytes");
        }
        var sha = MessageDigest.getInstance("SHA-256");
        requireRow(source, 1, sha.digest(new byte[]{'a', 0, 'b'}));
        requireRow(source, 0, new byte[32]);
        requireRow(source, 1, sha.digest(new byte[0]));
        require(!source.hasRemaining(), "No trailing bytes");
    }

    private static void requireRow(ByteBuffer source, int present, byte[] expected) {
        require(source.get() == present, "Exact input presence");
        byte[] digest = new byte[32];
        source.get(digest);
        require(MessageDigest.isEqual(digest, expected), "Independent input SHA-256");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
