package com.sentinelpay.ingestion.service;

import com.sentinelpay.common.events.TransactionEvent;
import com.sentinelpay.common.util.PciMaskingUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class TransactionProducerService {

    private static final Logger log = LoggerFactory.getLogger(TransactionProducerService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String transactionsRawTopic;
    private final String transactionsDlqTopic;

    public TransactionProducerService(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${sentinel.kafka.topics.transactions-raw:transactions.raw}") String transactionsRawTopic,
            @Value("${sentinel.kafka.topics.transactions-dlq:transactions.dlq}") String transactionsDlqTopic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.transactionsRawTopic = transactionsRawTopic;
        this.transactionsDlqTopic = transactionsDlqTopic;
    }

    /**
     * Publishes a TransactionEvent to transactions.raw keyed by cardId
     * to guarantee per-card chronological ordering in Kafka partitions.
     */
    public SendResult<String, Object> publishTransaction(TransactionEvent event) {
        try {
            CompletableFuture<SendResult<String, Object>> future =
                    kafkaTemplate.send(transactionsRawTopic, event.cardId(), event);
            SendResult<String, Object> result = future.get();

            log.info(
                    "Published transaction event: txnId={}, corrId={}, card={}, partition={}, offset={}",
                    event.transactionId(),
                    event.correlationId(),
                    PciMaskingUtil.maskCardNumber(event.cardId()),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset()
            );
            return result;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            routeToDlq(event, ex);
            throw new IllegalStateException("Interrupted while publishing transaction to Kafka", ex);
        } catch (Exception ex) {
            routeToDlq(event, ex);
            throw new IllegalStateException("Failed to publish transaction to Kafka", ex);
        }
    }

    private void routeToDlq(TransactionEvent event, Exception cause) {
        log.error(
                "Routing failed transaction to DLQ [{}]: txnId={}, corrId={}, card={}, reason={}",
                transactionsDlqTopic,
                event.transactionId(),
                event.correlationId(),
                PciMaskingUtil.maskCardNumber(event.cardId()),
                cause.getClass().getSimpleName()
        );
        try {
            kafkaTemplate.send(transactionsDlqTopic, event.cardId(), event);
        } catch (Exception dlqEx) {
            log.error("Failed to publish event to DLQ [{}]: {}", transactionsDlqTopic, dlqEx.getClass().getSimpleName());
        }
    }
}