package com.ledgercore.idempotency;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * SHA-256 over length-prefixed fields, so no field content can imitate a field
 * boundary. Fingerprints are stored permanently: changing this encoding makes
 * retries of earlier requests look like key reuse.
 */
public final class Fingerprint {

    private final StringBuilder canonical = new StringBuilder();

    public Fingerprint add(Object field) {
        if (field == null) {
            canonical.append("-;");
        } else {
            String text = field.toString();
            canonical.append(text.length()).append(':').append(text);
        }
        return this;
    }

    public String sha256() {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256")
                    .digest(canonical.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
