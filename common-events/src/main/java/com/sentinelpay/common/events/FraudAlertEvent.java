package com.sentinelpay.common.events;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Canonical immutable alert emitted by Apache Flink to Kafka topic: fraud.alerts
 */
public record FraudAlertEvent(
        String alertId,
        String transactionId,
        String correlationId,
        String cardId,
        String maskedCardNumber,
        String accountId,
        String merchantId,
        BigDecimal amount,
        String currency,
        RiskRuleType triggeredRule,
        int riskScore,
        String reason,
        double latitude,
        double longitude,
        Instant transactionTimestamp,
        Instant detectedAt
) implements Serializable {
}