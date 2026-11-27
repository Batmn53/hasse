package com.hasse.worker.runtime;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Locale;
import java.util.UUID;

/**
 * Generates unique per-process worker identifiers safe across scaled container replicas.
 */
public final class WorkerIdentity {

    private WorkerIdentity() {
    }

    public static String generate(String prefix) {
        String cleanPrefix = sanitize(prefix == null || prefix.isBlank() ? "worker" : prefix, "worker", 24);
        String host = sanitize(resolveHostname(), "host", 24);
        String randomSuffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        return cleanPrefix + "-" + host + "-" + randomSuffix;
    }

    private static String resolveHostname() {
        try {
            String host = InetAddress.getLocalHost().getHostName();
            return host == null || host.isBlank() ? "host" : host;
        } catch (UnknownHostException ex) {
            return "host";
        }
    }

    private static String sanitize(String raw, String fallback, int maxLen) {
        String cleaned = raw.trim()
                .toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9._-]+", "-")
                .replaceAll("(^-+|-+$)", "");
        if (cleaned.isEmpty()) {
            return fallback;
        }
        return cleaned.length() > maxLen ? cleaned.substring(0, maxLen) : cleaned;
    }
}
