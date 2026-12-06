package com.sentinelpay.ingestion.controller;

import com.sentinelpay.common.events.TransactionEvent;
import com.sentinelpay.ingestion.service.IdempotencyService;
import com.sentinelpay.ingestion.service.TransactionProducerService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/transactions")
public class TransactionController {

    private final IdempotencyService idempotencyService;
    private final TransactionProducerService producerService;

    public TransactionController(
            IdempotencyService idempotencyService,
            TransactionProducerService producerService
    ) {
        this.idempotencyService = idempotencyService;
        this.producerService = producerService;
    }

    @PostMapping
    public ResponseEntity<?> ingestTransaction(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestHeader(value = "X-Correlation-Id", required = false) String correlationIdHeader,
            @Valid @RequestBody TransactionEvent incoming
    ) {
        String effectiveIdempotencyKey = (idempotencyKey != null && !idempotencyKey.isBlank())
                ? idempotencyKey
                : incoming.transactionId();

        if (!idempotencyService.tryAcquire(effectiveIdempotencyKey)) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of(
                            "status", "DUPLICATE_IGNORED",
                            "idempotencyKey", effectiveIdempotencyKey,
                            "transactionId", incoming.transactionId()
                    ));
        }

        try {
            String correlationId = (correlationIdHeader != null && !correlationIdHeader.isBlank())
                    ? correlationIdHeader
                    : (incoming.correlationId() != null && !incoming.correlationId().isBlank()
                    ? incoming.correlationId()
                    : UUID.randomUUID().toString());

            Instant timestamp = (incoming.eventTimestamp() != null)
                    ? incoming.eventTimestamp()
                    : Instant.now();

            TransactionEvent normalizedEvent = new TransactionEvent(
                    incoming.transactionId(),
                    correlationId,
                    incoming.cardId(),
                    incoming.accountId(),
                    incoming.merchantId(),
                    incoming.merchantCategory(),
                    incoming.amount(),
                    incoming.currency(),
                    incoming.latitude(),
                    incoming.longitude(),
                    timestamp
            );

            SendResult<String, Object> result = producerService.publishTransaction(normalizedEvent);
            idempotencyService.markPublished(effectiveIdempotencyKey);

            return ResponseEntity.status(HttpStatus.ACCEPTED)
                    .body(Map.of(
                            "status", "ACCEPTED",
                            "transactionId", normalizedEvent.transactionId(),
                            "correlationId", correlationId,
                            "idempotencyKey", effectiveIdempotencyKey,
                            "partition", result.getRecordMetadata().partition(),
                            "offset", result.getRecordMetadata().offset()
                    ));
        } catch (Exception ex) {
            idempotencyService.release(effectiveIdempotencyKey);
            throw ex;
        }
    }
}