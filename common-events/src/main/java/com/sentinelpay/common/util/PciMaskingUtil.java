package com.sentinelpay.common.util;

/**
 * PCI-DSS compliant utility for masking sensitive PAN / Card identifiers
 * before writing to logs, Kafka alert payloads, or PostgreSQL audit tables.
 */
public final class PciMaskingUtil {

        private PciMaskingUtil() {
                // Utility class
        }

        public static String maskCardNumber(String cardId) {
                if (cardId == null || cardId.isBlank()) {
                        return "****-****-****-****";
                }
                String trimmed = cardId.replaceAll("[\\s-]", "");
                if (trimmed.length() <= 4) {
                        return "****-****-****-" + trimmed;
                }
                String lastFour = trimmed.substring(trimmed.length() - 4);
                return "****-****-****-" + lastFour;
        }
}