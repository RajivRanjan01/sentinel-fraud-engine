package com.sentinelpay.job;

import com.fasterxml.jackson.databind.*;
import com.sentinelpay.common.events.*;
import com.sentinelpay.common.util.PciMaskingUtil;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.*;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.*;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import java.time.*;
import java.util.*;
import java.math.*;

public class Job extends KeyedProcessFunction<String,String,String> {
    static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT);

    static TransactionEvent read(String line) {
        try { return JSON.readValue(line, TransactionEvent.class); }
        catch (Exception e) { throw new IllegalArgumentException("Invalid transaction JSON"); }
    }

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10000);
        env.setStateBackend(new org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend(true));
        String brokers = args.length == 0 ? "kafka:29092" : args[0];
        var source = KafkaSource.<String>builder().setBootstrapServers(brokers)
            .setTopics("transactions.raw").setGroupId("sentinel-risk")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new SimpleStringSchema()).build();
        var sink = KafkaSink.<String>builder().setBootstrapServers(brokers)
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic("fraud.alerts")
                .setValueSerializationSchema(new SimpleStringSchema()).build()).build();
        env.fromSource(source, WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
            .withTimestampAssigner((line, t) -> read(line).eventTimestamp().toEpochMilli())
            .withIdleness(Duration.ofSeconds(10)), "transactions")
            .keyBy(line -> read(line).cardId()).process(new Job()).sinkTo(sink);
        env.execute("SentinelPay");
    }

    private transient MapState<Long,String> pending;
    private transient MapState<Long,Integer> windows;
    private transient ValueState<String> previous;
    private transient ValueState<Long> count;
    private transient ValueState<BigDecimal> average;

    private <T> ValueState<T> value(String name, Class<T> type) {
        var descriptor = new ValueStateDescriptor<>(name,type);
        descriptor.enableTimeToLive(ttl());
        return getRuntimeContext().getState(descriptor);
    }

    private StateTtlConfig ttl() {
        return StateTtlConfig.newBuilder(Duration.ofDays(7)).build();
    }

    @Override public void open(org.apache.flink.api.common.functions.OpenContext ctx) {
        var buffer = new MapStateDescriptor<>("pending",Long.class,String.class);
        var buckets = new MapStateDescriptor<>("windows",Long.class,Integer.class);
        buffer.enableTimeToLive(ttl());
        buckets.enableTimeToLive(ttl());
        pending = getRuntimeContext().getMapState(buffer);
        windows = getRuntimeContext().getMapState(buckets);
        previous = value("location",String.class);
        count = value("count",Long.class);
        average = value("ema",BigDecimal.class);
    }

    @Override public void processElement(String line, Context ctx, Collector<String> out) throws Exception {
        long t = ctx.timestamp();
        if (t <= ctx.timerService().currentWatermark()) return;
        String batch = pending.get(t);
        String normalized = JSON.writeValueAsString(read(line));
        pending.put(t, batch == null ? normalized : batch + "\n" + normalized);
        ctx.timerService().registerEventTimeTimer(t);
    }

    @Override public void onTimer(long t, OnTimerContext ctx, Collector<String> out) throws Exception {
        windows.remove(t);
        String batch = pending.get(t);
        if (batch == null) return;
        pending.remove(t);
        for (String line : batch.split("\n")) {
            var event = read(line);
            boolean burst = false;
            for (long end = Math.floorDiv(t,10000)*10000+10000; end <= t+60000; end+=10000) {
                Integer hits = windows.get(end);
                if (hits == null) ctx.timerService().registerEventTimeTimer(end);
                windows.put(end,hits == null ? 1 : hits+1);
                burst |= hits != null && hits >= 3;
            }
            if (burst) emit(event,RiskRuleType.VELOCITY_SPIKE,out);
            if (previous.value()!=null && impossible(read(previous.value()),event))
                emit(event,RiskRuleType.IMPOSSIBLE_TRAVEL,out);
            previous.update(line);
            long n = count.value()==null ? 0 : count.value();
            BigDecimal mean = average.value();
            if (n>=5 && mean!=null && event.amount().compareTo(mean.multiply(BigDecimal.valueOf(4)))>0)
                emit(event,RiskRuleType.BEHAVIORAL_AMOUNT_SPIKE,out);
            average.update(mean==null ? event.amount() : mean.multiply(new BigDecimal("0.8"))
                .add(event.amount().multiply(new BigDecimal("0.2"))).round(MathContext.DECIMAL64));
            count.update(n+1);
        }
    }

    static boolean impossible(TransactionEvent a, TransactionEvent b) {
        double x = Math.toRadians(a.latitude()), y = Math.toRadians(b.latitude());
        double h = Math.pow(Math.sin((x-y)/2),2) + Math.cos(x)*Math.cos(y)*
            Math.pow(Math.sin(Math.toRadians(a.longitude()-b.longitude())/2),2);
        double km = 12742*Math.asin(Math.sqrt(Math.min(1,h)));
        return km > Duration.between(a.eventTimestamp(),b.eventTimestamp()).toMillis()*900.0/3600000;
    }

    void emit(TransactionEvent e, RiskRuleType rule, Collector<String> out) throws Exception {
        String mask = PciMaskingUtil.maskCardNumber(e.cardId());
        out.collect(JSON.writeValueAsString(new FraudAlertEvent(UUID.randomUUID().toString(),
            e.transactionId(),e.correlationId(),mask,mask,e.accountId(),e.merchantId(),e.amount(),
            e.currency(),rule,rule.getBaseRiskScore(),rule.getDescription(),e.latitude(),e.longitude(),
            e.eventTimestamp(),Instant.now())));
    }
}
