package com.sentinelpay.ingestion.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
public class IdempotencyService {

    private static final String KEY_PREFIX = "sentinel:idempotency:";
    private static final String RESERVATION = "RESERVED";

    private final StringRedisTemplate redisTemplate;
    private final Duration ttl;

    public IdempotencyService(
            StringRedisTemplate redisTemplate,
            @Value("${sentinel.idempotency.ttl-hours:24}") long ttlHours
    ) {
        this.redisTemplate = redisTemplate;
        this.ttl = Duration.ofHours(ttlHours);
    }

    /**
     * Atomically claims an idempotency key using Redis SETNX + TTL.
     * Returns true if this is the first request for the key; false if already seen.
     */
    public boolean tryAcquire(String idempotencyKey) {
        Boolean acquired = redisTemplate.opsForValue()
                .setIfAbsent(KEY_PREFIX + idempotencyKey, RESERVATION, ttl);
        return Boolean.TRUE.equals(acquired);
    }

    /**
     * Releases the key on downstream failure so a retry can re-attempt safely.
     */
    public void release(String idempotencyKey) {
        redisTemplate.delete(KEY_PREFIX + idempotencyKey);
    }
}
