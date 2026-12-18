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
