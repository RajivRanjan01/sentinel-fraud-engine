package com.sentinelpay.common.events;

import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Canonical immutable event published to Kafka topic: transactions.raw
 * Partitioned by cardId to guarantee strict chronological ordering per card.
 */
public record TransactionEvent(
        @NotBlank(message = "transactionId is required")
        String transactionId,

        String correlationId,

        @NotBlank(message = "cardId is required")
        String cardId,

        @NotBlank(message = "accountId is required")
        String accountId,

        @NotBlank(message = "merchantId is required")
        String merchantId,

        @NotBlank(message = "merchantCategory is required")
        String merchantCategory,

        @NotNull(message = "amount is required")
        @Positive(message = "amount must be strictly positive")
        BigDecimal amount,

        @NotBlank(message = "currency is required")
        String currency,

        @DecimalMin(value = "-90.0", message = "latitude must be >= -90")
        @DecimalMax(value = "90.0", message = "latitude must be <= 90")
        double latitude,

        @DecimalMin(value = "-180.0", message = "longitude must be >= -180")
        @DecimalMax(value = "180.0", message = "longitude must be <= 180")
        double longitude,

        @NotNull(message = "eventTimestamp is required")
        Instant eventTimestamp
) implements Serializable {
}