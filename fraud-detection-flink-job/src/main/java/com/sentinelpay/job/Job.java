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
    private transient ValueState<CardHistory> history;

    public static class CardHistory {
        public long count;
        public long latest;
        public long second;
        public long third;
        public double latitude;
        public double longitude;
        public BigDecimal mean;

        boolean isBurst(long timestamp) {
            // The earliest aligned window containing this payment includes the most prior payments.
            long start = Math.floorDiv(timestamp, 10_000L) * 10_000L - 50_000L;
            return count >= 3 && third >= start;
        }

        void add(TransactionEvent event, long timestamp) {
            third = second;
            second = latest;
            latest = timestamp;
            latitude = event.latitude();
            longitude = event.longitude();
            mean = mean == null ? event.amount() : mean.multiply(BigDecimal.valueOf(8,1))
                .add(event.amount().multiply(BigDecimal.valueOf(2,1))).round(MathContext.DECIMAL64);
            count++;
        }
    }

    @Override public void open(org.apache.flink.api.common.functions.OpenContext ctx) {
        var ttl = StateTtlConfig.newBuilder(Duration.ofDays(7)).build();
        var buffer = new MapStateDescriptor<>("pending",Long.class,String.class);
        var cards = new ValueStateDescriptor<>("card-history",CardHistory.class);
        buffer.enableTimeToLive(ttl);
        cards.enableTimeToLive(ttl);
        pending = getRuntimeContext().getMapState(buffer);
        history = getRuntimeContext().getState(cards);
    }

    @Override public void processElement(String line, Context ctx, Collector<String> out) throws Exception {
        long t = ctx.timestamp();
        if (t <= ctx.timerService().currentWatermark()) return;
        String batch = pending.get(t);
        String normalized = line.indexOf('\n') < 0 ? line : JSON.writeValueAsString(read(line));
        pending.put(t, batch == null ? normalized : batch + "\n" + normalized);
        ctx.timerService().registerEventTimeTimer(t);
    }

    @Override public void onTimer(long t, OnTimerContext ctx, Collector<String> out) throws Exception {
        String batch = pending.get(t);
        if (batch == null) return;
        pending.remove(t);
        CardHistory card = history.value();
        if (card == null) card = new CardHistory();
        for (var event : ordered(batch)) {
            if (card.isBurst(t)) emit(event,RiskRuleType.VELOCITY_SPIKE,out);
            if (card.count > 0 && impossible(card,event))
                emit(event,RiskRuleType.IMPOSSIBLE_TRAVEL,out);
            if (card.count >= 5 && event.amount().compareTo(card.mean.multiply(BigDecimal.valueOf(4))) > 0)
                emit(event,RiskRuleType.BEHAVIORAL_AMOUNT_SPIKE,out);
            card.add(event,t);
        }
        history.update(card);
    }

    static List<TransactionEvent> ordered(String batch) {
        if (!batch.contains("\n")) return List.of(read(batch));
        return batch.lines().map(Job::read)
            .sorted(Comparator.comparing(TransactionEvent::eventTimestamp)).toList();
    }

    static boolean impossible(CardHistory a, TransactionEvent b) {
        double x = Math.toRadians(a.latitude), y = Math.toRadians(b.latitude());
        double h = Math.pow(Math.sin((x-y)/2),2) + Math.cos(x)*Math.cos(y)*
            Math.pow(Math.sin(Math.toRadians(a.longitude-b.longitude())/2),2);
        double km = 12742*Math.asin(Math.sqrt(Math.min(1,h)));
        return km > (b.eventTimestamp().toEpochMilli()-a.latest)*900.0/3600000;
    }
    void emit(TransactionEvent e, RiskRuleType rule, Collector<String> out) throws Exception {
        String mask = PciMaskingUtil.maskCardNumber(e.cardId());
        out.collect(JSON.writeValueAsString(new FraudAlertEvent(UUID.randomUUID().toString(),
            e.transactionId(),e.correlationId(),mask,mask,e.accountId(),e.merchantId(),e.amount(),
            e.currency(),rule,rule.getBaseRiskScore(),rule.getDescription(),e.latitude(),e.longitude(),
            e.eventTimestamp(),Instant.now())));
    }
}
