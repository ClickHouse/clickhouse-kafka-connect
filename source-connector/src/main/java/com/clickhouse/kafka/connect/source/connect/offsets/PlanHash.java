package com.clickhouse.kafka.connect.source.connect.offsets;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * The hash a plan is stored and referenced by: the first 128 bits of SHA-256 over the stored JSON
 * string, in hex. It is computed from the stored string as is, never from a re-serialized copy.
 */
final class PlanHash {

    private static final int BYTES = 16;
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private PlanHash() {}

    static String of(String storedJson) {
        byte[] digest = sha256().digest(storedJson.getBytes(UTF_8));
        char[] hex = new char[BYTES * 2];
        for (int i = 0; i < BYTES; i++) {
            hex[2 * i] = HEX[(digest[i] >> 4) & 0xf];
            hex[2 * i + 1] = HEX[digest[i] & 0xf];
        }
        return new String(hex);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every JVM provides SHA-256", e);
        }
    }
}
