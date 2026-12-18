package com.sentinelpay.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import java.net.*;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class ToolsTest {
    @Test void trafficAndPercentiles() {
        var now = Instant.now();
        assertEquals(Load.event("run",0,now).cardId(),Load.event("run",5,now).cardId());
        assertEquals(50,Load.event("run",7,now).latitude());
        assertEquals(100,Load.event("run",13,now).amount().intValueExact());
        assertNotEquals(Load.event("run",14,now).cardId(),Load.event("run",15,now).cardId());
        assertEquals(2,Load.percentile(new long[]{1000000,2000000,3000000},50));
        assertEquals(3,Load.percentile(new long[]{1000000,2000000,3000000},99));
    }

    @Test void exactOffsetAndGuardedReplay() throws Exception {
        try (var kafka = new KafkaContainer("apache/kafka:3.8.0")) {
            kafka.start();
            String brokers = kafka.getBootstrapServers();
            var json = new ObjectMapper().findAndRegisterModules();
            String payload = json.writeValueAsString(Load.event("run",7,Instant.now()));
            long offset;
            try (var producer = new KafkaProducer<>(Map.<String,Object>of("bootstrap.servers",brokers),
                    new StringSerializer(),new StringSerializer())) {
                producer.send(new ProducerRecord<>("transactions.dlq",0,"other","{}")).get();
                offset = producer.send(new ProducerRecord<>("transactions.dlq",0,"key",payload)).get().offset();
            }
            String body = Replay.inspect(brokers,0,offset);
            assertEquals(payload,body);
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
            var calls = new AtomicInteger();
            server.createContext("/", exchange -> {
                calls.incrementAndGet();
                boolean ok = "run-7".equals(exchange.getRequestHeaders().getFirst("Idempotency-Key"))
                    && payload.equals(new String(exchange.getRequestBody().readAllBytes(),java.nio.charset.StandardCharsets.UTF_8));
                exchange.sendResponseHeaders(ok ? 202 : 400,-1);
                exchange.close();
            });
            server.start();
            try {
                var url = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
                assertThrows(IllegalArgumentException.class,()->Replay.replay(body,"wrong",url));
                assertEquals(202,Replay.replay(body,"run-7",url));
                assertEquals(1,calls.get());
            } finally { server.stop(0); }
        }
    }
}
