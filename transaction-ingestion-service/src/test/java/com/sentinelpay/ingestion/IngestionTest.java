package com.sentinelpay.ingestion;

import com.sentinelpay.ingestion.controller.TransactionController;
import com.sentinelpay.ingestion.service.*;
import com.sentinelpay.common.events.TransactionEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.data.redis.core.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.time.Duration;

class IngestionTest {
    @Test void suppressesDuplicate() {
        var redis=mock(StringRedisTemplate.class,RETURNS_DEEP_STUBS);
        when(redis.opsForValue().setIfAbsent("sentinel:idempotency:key","IN_PROGRESS",Duration.ofHours(24)))
            .thenReturn(true,false);
        var keys=new IdempotencyService(redis,24);
        assertTrue(keys.tryAcquire("key"));
        var producer=mock(TransactionProducerService.class);
        var controller=new TransactionController(keys,producer);
        var event=mock(TransactionEvent.class);
        when(event.transactionId()).thenReturn("tx");
        assertEquals(409,controller.ingestTransaction("key",null,event).getStatusCode().value());
        verifyNoInteractions(producer);
    }

    @Test @SuppressWarnings("unchecked") void routesFailure() {
        KafkaTemplate<String,Object> kafka=mock(KafkaTemplate.class);
        var event=mock(TransactionEvent.class);
        when(event.cardId()).thenReturn("token1234");
        when(kafka.send("raw","token1234",event)).thenThrow(new IllegalStateException());
        assertThrows(IllegalStateException.class,()->new TransactionProducerService(kafka,"raw","dlq")
            .publishTransaction(event));
        verify(kafka).send("dlq","token1234",event);
    }
}
