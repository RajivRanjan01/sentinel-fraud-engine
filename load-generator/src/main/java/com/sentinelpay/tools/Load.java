package com.sentinelpay.tools;

import com.fasterxml.jackson.databind.*;
import com.sentinelpay.common.events.TransactionEvent;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public final class Load {
    private static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    private static final URI API = URI.create("http://127.0.0.1:8082/api/v1/transactions");

    public static TransactionEvent event(String run, int i, Instant timestamp) {
        int j = i % 100;
        String group = j < 6 ? "burst" : j < 8 ? "travel" : j < 14 ? "spend" : "normal" + j;
        String card = run + "-" + i / 100 + "-" + group + "1234";
        return new TransactionEvent(run + "-" + i, run, card, "demo", "store", "food",
            BigDecimal.valueOf(j == 13 ? 100 : 10), "USD", j == 7 ? 50 : 0, 0, timestamp);
    }

    public static double percentile(long[] sorted, int percent) {
        if (sorted.length == 0) return Double.NaN;
        return sorted[(int)Math.ceil(sorted.length * percent / 100.0) - 1] / 1e6;
    }

    public static void main(String[] args) throws Exception {
        int rate = args.length > 0 ? Integer.parseInt(args[0]) : 1000;
        int seconds = args.length > 1 ? Integer.parseInt(args[1]) : 60;
        int warmup = args.length > 2 ? Integer.parseInt(args[2]) : 0;
        if (args.length > 3 || warmup < 0 || warmup > 120 || rate <= 0 || seconds <= 0 || (long)rate * seconds > 10_000_000)
            throw new IllegalArgumentException("Expected positive TPS and seconds, up to ten million requests");
        try (var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            if (warmup > 0) {
                System.out.println("Warmup");
                run(client, Math.min(rate, 400), warmup);
            }
            System.out.println("Measurement");
            run(client, rate, seconds);
        }
    }

    private static void run(HttpClient client, int rate, int seconds) throws Exception {
        String run = UUID.randomUUID().toString();
        System.out.println("Run " + run);
        long[] latencies = new long[rate * seconds];
        var slots = new Semaphore(64);
        var accepted = new AtomicInteger();

        long start;
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            start = System.nanoTime();
            Instant base = Instant.now();
            for (int i = 0; i < latencies.length; i++) {
                int index = i;
                long delay = i * 1_000_000_000L / rate;
                long remaining;
                while ((remaining = start + delay - System.nanoTime()) > 0) {
                    LockSupport.parkNanos(remaining);
                    if (Thread.interrupted()) throw new InterruptedException();
                }
                slots.acquire();
                workers.execute(() -> {
                    long scheduled = start + delay;
                    try {
                        var payment = event(run, index, base.plusNanos(delay));
                        var request = HttpRequest.newBuilder(API).timeout(Duration.ofSeconds(15))
                            .header("Idempotency-Key", payment.transactionId()).header("Content-Type","application/json")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(payment))).build();
                        if (client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() == 202)
                            accepted.incrementAndGet();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    } catch (java.io.IOException failure) {
                        // Count transport failures with unsuccessful HTTP responses.
                    } finally {
                        latencies[index] = System.nanoTime() - scheduled;
                        slots.release();
                    }
                });
            }
        }
        double elapsed = (System.nanoTime() - start) / 1e9;
        long[] samples = Arrays.stream(latencies).filter(t -> t > 0).sorted().toArray();
        int dropped = latencies.length - samples.length;
        int failures = samples.length - accepted.get();
        System.out.printf(Locale.ROOT,
            "accepted=%d failures=%d dropped=%d acceptedTPS=%.2f p50=%.2fms p95=%.2fms p99=%.2fms%n",
            accepted.get(), failures, dropped, accepted.get()/elapsed,
            percentile(samples,50), percentile(samples,95), percentile(samples,99));
        if (failures > 0 || dropped > 0) throw new IllegalStateException("Incomplete run");
    }
}
