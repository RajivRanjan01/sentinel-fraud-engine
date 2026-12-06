package com.sentinelpay.common.util;

public final class PciMaskingUtil {

        private PciMaskingUtil() {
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