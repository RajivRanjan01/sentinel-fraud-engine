package com.sentinelpay.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinelpay.common.events.TransactionEvent;
import com.sentinelpay.common.util.PciMaskingUtil;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;

public final class Replay {
    private static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules();

    public static void main(String[] args) throws Exception {
        if (args.length != 2 && !(args.length == 4 && args[2].equals("--replay-id")))
            throw new IllegalArgumentException("Expected partition offset [--replay-id transactionId]");
        String body = inspect("127.0.0.1:9092", Integer.parseInt(args[0]), Long.parseLong(args[1]));
        var event = JSON.readValue(body, TransactionEvent.class);
        System.out.printf("%s %s %s%n", event.transactionId(),
            PciMaskingUtil.maskCardNumber(event.cardId()), event.eventTimestamp());
        if (args.length == 4) {
            int status = replay(body, args[3], URI.create("http://127.0.0.1:8082/api/v1/transactions"));
            System.out.println("HTTP " + status);
            if (status != 202) throw new IllegalStateException("Replay was not accepted");
        }
    }

    public static String inspect(String brokers, int partition, long offset) {
        if (partition < 0 || offset < 0) throw new IllegalArgumentException("Negative position");
        var topic = new TopicPartition("transactions.dlq", partition);
        var config = Map.<String,Object>of("bootstrap.servers", brokers, "enable.auto.commit", false,
            "auto.offset.reset", "none", "max.poll.records", 1);
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(topic));
            consumer.seek(topic, offset);
            for (var record : consumer.poll(Duration.ofSeconds(15))) {
                if (record.offset() == offset && record.value() != null) return record.value();
            }
            throw new IllegalStateException("Offset unavailable");
        }
    }

    public static int replay(String body, String expectedId, URI endpoint) throws Exception {
        var event = JSON.readValue(body, TransactionEvent.class);
        if (expectedId.isBlank() || !expectedId.equals(event.transactionId()))
            throw new IllegalArgumentException("Transaction mismatch");
        var request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(15))
            .header("Content-Type", "application/json").header("Idempotency-Key", expectedId)
            .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        }
    }
}
