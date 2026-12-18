package com.sentinelpay.job;

import com.sentinelpay.common.events.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.time.*;
import java.math.BigDecimal;
import static org.junit.jupiter.api.Assertions.*;

class JobTest {
    @Test void alignedWindowBoundary() {
        var card = new Job.CardHistory();
        card.count = 3;
        card.third = 0;
        assertTrue(card.isBurst(59999));
        assertFalse(card.isBurst(60000));
        card.third = 10000;
        assertTrue(card.isBurst(69999));
        card.count = 2;
        assertFalse(card.isBurst(69999));
    }

    @Test void ordersPaymentsWithinOneMillisecond() throws Exception {
        var later = new TransactionEvent("later","c","token1234","a","m","food",
            BigDecimal.TEN,"USD",0,0,Instant.ofEpochSecond(1,950000));
        var earlier = new TransactionEvent("earlier","c","token1234","a","m","food",
            BigDecimal.ONE,"USD",0,0,Instant.ofEpochSecond(1,100));
        var batch = Job.JSON.writeValueAsString(later) + "\n" + Job.JSON.writeValueAsString(earlier);
        assertEquals(List.of(earlier,later),Job.ordered(batch));
    }

    @Test void ordersAndScores() throws Exception {
        var env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<String> input=new ArrayList<>();
        for (int i:new int[]{0,1,2,5,3,4}) {
            var event=new TransactionEvent("tx"+i,"c","4111111111111111","a","m","food",
                new BigDecimal(i==5?"50.01":"10.00"),"USD",i==5?40:0,0,Instant.ofEpochSecond(i));
            input.add(Job.JSON.writeValueAsString(event));
        }
        var results=env.fromCollection(input).assignTimestampsAndWatermarks(
            WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
            .withTimestampAssigner((s,t)->Job.read(s).eventTimestamp().toEpochMilli()))
            .keyBy(s->Job.read(s).cardId()).process(new Job()).executeAndCollect(10);
        assertEquals(5,results.size());
        var rules=EnumSet.noneOf(RiskRuleType.class);
        for (String line:results) {
            assertFalse(line.contains("4111111111111111"));
            var alert=Job.JSON.readValue(line,FraudAlertEvent.class);
            if (alert.transactionId().equals("tx5")) rules.add(alert.triggeredRule());
        }
        assertEquals(EnumSet.allOf(RiskRuleType.class),rules);
    }
}
