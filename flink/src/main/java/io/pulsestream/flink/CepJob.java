package io.pulsestream.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternSelectFunction;
import org.apache.flink.cep.PatternStream;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.IterativeCondition;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * flink-cep: two anomaly-detection sub-pipelines feeding alerts.anomalies.
 *
 * 1. Security (raw.logs + raw.transactions, keyed by user/customer):
 *    >=2 failed logins -> password reset -> login from a new country ->
 *    large transaction (>= $5000) within 10 minutes -> SECURITY_ANOMALY.
 *    Producers (producers/log_producer.py, producers/transaction_producer.py)
 *    play this attack for cust_00042 every ~10 min.
 *
 * 2. Equipment (enriched.events, keyed by device): rising temperature AND
 *    vibration AND pressure across 3 consecutive 1-minute windows ->
 *    PREDICTED_EQUIPMENT_FAILURE.
 */
public final class CepJob {

    static final String GROUP_ID = "flink-cep";
    static final double LARGE_TRANSACTION_THRESHOLD = 5000.0;
    private static final Logger LOG = LoggerFactory.getLogger(CepJob.class);

    public static void main(String[] args) throws Exception {
        Cli cli = Cli.parse(args);
        RegistryClient registry = new RegistryClient(cli.registry());

        Schema alertSchema = registry.latestSchema(Topics.subjectFor(Topics.ALERTS_ANOMALIES));
        int alertSchemaId = registry.latestSchemaId(Topics.subjectFor(Topics.ALERTS_ANOMALIES));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Avro records cross operator boundaries (keyBy/union) via Kryo; register
        // the Avro-aware codecs or the shuffle dies on Schema$Field.reserved.
        AvroSerde.registerAvroKryo(env);
        env.setParallelism(2);
        env.enableCheckpointing(10_000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage(cli.checkpointDir());
        env.setRestartStrategy(
                RestartStrategies.fixedDelayRestart(Integer.MAX_VALUE, 10_000L));

        // ---- security pipeline: raw.logs + raw.transactions --------------
        DataStream<SecurityEvent> authEvents = env
                .fromSource(source(cli, Topics.RAW_LOGS),
                        WatermarkStrategy.noWatermarks(), Topics.RAW_LOGS)
                .process(new LogDecoder(registry));
        DataStream<SecurityEvent> txnEvents = env
                .fromSource(source(cli, Topics.RAW_TRANSACTIONS),
                        WatermarkStrategy.noWatermarks(), Topics.RAW_TRANSACTIONS)
                .process(new TxnDecoder(registry));

        DataStream<SecurityEvent> securityStream = authEvents.union(txnEvents)
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<SecurityEvent>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                                .withTimestampAssigner((e, ts) -> e.ts));

        PatternStream<SecurityEvent> securityPattern = CEP.pattern(
                securityStream.keyBy(e -> e.entityId), securityPattern());
        DataStream<GenericRecord> securityAlerts = securityPattern
                .select(new SecurityAlert(new AvroSerde.SchemaRef(alertSchema.toString())));

        // ---- equipment pipeline: enriched.events -------------------------
        DataStream<GenericRecord> enriched = env
                .fromSource(source(cli, Topics.ENRICHED_EVENTS),
                        WatermarkStrategy.noWatermarks(), Topics.ENRICHED_EVENTS)
                .flatMap(new EnrichedDecoder(registry))
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<GenericRecord>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                                .withTimestampAssigner(
                                        (rec, ts) -> AvroSerde.lng(rec, "timestamp")));

        DataStream<MinuteStats> minuteStats = enriched
                .keyBy(rec -> AvroSerde.str(rec, "device_id"))
                .window(TumblingEventTimeWindows.of(Time.minutes(1)))
                .allowedLateness(Time.seconds(30))
                .aggregate(new MinuteAgg(), new StampWindowStart());

        PatternStream<MinuteStats> equipmentPattern = CEP.pattern(
                minuteStats.keyBy(s -> s.deviceId), equipmentPattern());
        DataStream<GenericRecord> equipmentAlerts = equipmentPattern
                .select(new EquipmentAlert(new AvroSerde.SchemaRef(alertSchema.toString())));

        // ---- shared sink: alerts.anomalies keyed by entity_id ------------
        KafkaSink<GenericRecord> sink = KafkaSink.<GenericRecord>builder()
                .setBootstrapServers(cli.bootstrap())
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(Topics.ALERTS_ANOMALIES)
                                .setKeySerializationSchema(new ValidateJob.KeySerializer("entity_id"))
                                .setValueSerializationSchema(
                                        new ValidateJob.ValueSerializer(alertSchema, alertSchemaId))
                                .build())
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("pulsestream-cep-alerts-")
                .build();
        securityAlerts.union(equipmentAlerts).sinkTo(sink).name("alerts.anomalies");

        env.execute("CepJob");
    }

    static KafkaSource<byte[]> source(Cli cli, String topic) {
        return KafkaSource.<byte[]>builder()
                .setBootstrapServers(cli.bootstrap())
                .setGroupId(GROUP_ID)
                .setTopics(topic)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new AvroSerde.BytesDeserializer())
                .build();
    }

    // ------------------------------------------------------------------
    // shared event model
    // ------------------------------------------------------------------
    /** One security-relevant event from raw.logs or raw.transactions. */
    public static final class SecurityEvent implements Serializable {
        public String entityId;   // user_id or customer_id
        public String subtype;    // login_failure | password_reset | login_success | transaction
        public long ts;
        public Double amount;
        public String country;

        public SecurityEvent() {
        }

        SecurityEvent(String entityId, String subtype, long ts, Double amount, String country) {
            this.entityId = entityId;
            this.subtype = subtype;
            this.ts = ts;
            this.amount = amount;
            this.country = country;
        }
    }

    /** Per-device 1-minute window stats for the equipment pattern. */
    public static final class MinuteStats implements Serializable {
        public String deviceId;
        public String region;
        public double avgTemp;
        public double avgVib;
        public double avgPress;
        public long windowStart;

        public MinuteStats() {
        }
    }

    // ------------------------------------------------------------------
    // decoders
    // ------------------------------------------------------------------

    /** raw.logs -> security events. Mirrors producers/log_producer.py messages:
     *  "login_failure for <user>: ...", "password_reset requested for <user>",
     *  "login_success for <user>; token issued". */
    static final class LogDecoder extends ProcessFunction<byte[], SecurityEvent> {
        private final RegistryClient registry;

        LogDecoder(RegistryClient registry) {
            this.registry = registry;
        }

        @Override
        public void processElement(byte[] payload, Context ctx, Collector<SecurityEvent> out) {
            GenericRecord rec;
            try {
                rec = AvroSerde.decode(payload, registry);
            } catch (Exception e) {
                return; // non-security lane: skip undecodable records
            }
            String message = AvroSerde.str(rec, "message");
            String userId = AvroSerde.str(rec, "user_id");
            if (message == null || userId == null) {
                return;
            }
            String subtype;
            if (message.startsWith("login_failure")) {
                subtype = "login_failure";
            } else if (message.startsWith("password_reset")) {
                subtype = "password_reset";
            } else if (message.startsWith("login_success")) {
                subtype = "login_success";
            } else {
                return;
            }
            out.collect(new SecurityEvent(userId, subtype,
                    AvroSerde.lng(rec, "timestamp"),
                    null, AvroSerde.str(rec, "country")));
        }
    }

    /** raw.transactions -> security events (large-transaction step). */
    static final class TxnDecoder extends ProcessFunction<byte[], SecurityEvent> {
        private final RegistryClient registry;

        TxnDecoder(RegistryClient registry) {
            this.registry = registry;
        }

        @Override
        public void processElement(byte[] payload, Context ctx, Collector<SecurityEvent> out) {
            GenericRecord rec;
            try {
                rec = AvroSerde.decode(payload, registry);
            } catch (Exception e) {
                return;
            }
            String customerId = AvroSerde.str(rec, "customer_id");
            if (customerId == null) {
                return;
            }
            out.collect(new SecurityEvent(customerId, "transaction",
                    AvroSerde.lng(rec, "timestamp"),
                    AvroSerde.optNum(rec, "amount"),
                    AvroSerde.str(rec, "country")));
        }
    }

    /** enriched.events bytes -> GenericRecord (skip undecodable). */
    static final class EnrichedDecoder implements FlatMapFunction<byte[], GenericRecord> {
        private final RegistryClient registry;

        EnrichedDecoder(RegistryClient registry) {
            this.registry = registry;
        }

        @Override
        public void flatMap(byte[] payload, Collector<GenericRecord> out) {
            try {
                out.collect(AvroSerde.decode(payload, registry));
            } catch (Exception e) {
                // validated/enriched lane is contractually decodable
            }
        }
    }

    // ------------------------------------------------------------------
    // security pattern
    // ------------------------------------------------------------------
    static Pattern<SecurityEvent, ?> securityPattern() {
        return Pattern.<SecurityEvent>begin("login_failure")
                .where(new SimpleCondition<SecurityEvent>() {
                    @Override
                    public boolean filter(SecurityEvent e) {
                        return "login_failure".equals(e.subtype);
                    }
                })
                .timesOrMore(2)
                .followedBy("password_reset")
                .where(new SimpleCondition<SecurityEvent>() {
                    @Override
                    public boolean filter(SecurityEvent e) {
                        return "password_reset".equals(e.subtype);
                    }
                })
                .followedBy("new_country_login")
                .where(new IterativeCondition<SecurityEvent>() {
                    @Override
                    public boolean filter(SecurityEvent e, Context<SecurityEvent> ctx)
                            throws Exception {
                        if (!"login_success".equals(e.subtype) || e.country == null) {
                            return false;
                        }
                        for (SecurityEvent failure : ctx.getEventsForPattern("login_failure")) {
                            if (e.country.equals(failure.country)) {
                                return false; // same country as the failed logins
                            }
                        }
                        return true;
                    }
                })
                .followedBy("large_transaction")
                .where(new SimpleCondition<SecurityEvent>() {
                    @Override
                    public boolean filter(SecurityEvent e) {
                        return "transaction".equals(e.subtype)
                                && e.amount != null
                                && e.amount >= LARGE_TRANSACTION_THRESHOLD;
                    }
                })
                .within(org.apache.flink.streaming.api.windowing.time.Time.minutes(10));
    }

    static final class SecurityAlert implements PatternSelectFunction<SecurityEvent, GenericRecord> {
        private final AvroSerde.SchemaRef alertSchema;
        private final ObjectMapper json = new ObjectMapper();

        SecurityAlert(AvroSerde.SchemaRef alertSchema) {
            this.alertSchema = alertSchema;
        }

        @Override
        public GenericRecord select(Map<String, List<SecurityEvent>> match) throws Exception {
            List<SecurityEvent> failures = match.getOrDefault("login_failure", new ArrayList<>());
            SecurityEvent reset = first(match.get("password_reset"));
            SecurityEvent login = first(match.get("new_country_login"));
            SecurityEvent txn = first(match.get("large_transaction"));
            String entityId = txn != null ? txn.entityId
                    : (login != null ? login.entityId : (reset != null ? reset.entityId : "unknown"));

            Map<String, Object> details = new LinkedHashMap<>();
            details.put("pattern", "security");
            details.put("failed_logins", failures.size());
            List<String> failureCountries = new ArrayList<>();
            for (SecurityEvent f : failures) {
                if (f.country != null && !failureCountries.contains(f.country)) {
                    failureCountries.add(f.country);
                }
            }
            details.put("failure_countries", failureCountries);
            details.put("new_country", login == null ? null : login.country);
            details.put("transaction_amount", txn == null ? null : txn.amount);

            GenericRecord alert = new GenericData.Record(alertSchema.get());
            alert.put("alert_id", "alr_" + UUID.randomUUID());
            alert.put("anomaly_type", "SECURITY_ANOMALY");
            alert.put("severity", "high");
            alert.put("entity_type", "customer");
            alert.put("entity_id", entityId);
            alert.put("region", null);
            alert.put("score", null);
            alert.put("details", json.writeValueAsString(details));
            alert.put("event_time", txn != null ? txn.ts : System.currentTimeMillis());
            alert.put("detected_at", System.currentTimeMillis());
            return alert;
        }

        private SecurityEvent first(List<SecurityEvent> list) {
            return list == null || list.isEmpty() ? null : list.get(0);
        }
    }

    // ------------------------------------------------------------------
    // equipment pattern
    // ------------------------------------------------------------------
    static final class MinuteAcc implements Serializable {
        double sumTemp; long tempN;
        double sumVib; long vibN;
        double sumPress; long pressN;
        String deviceId;
        String region;
    }

    static final class MinuteAgg
            implements AggregateFunction<GenericRecord, MinuteAcc, MinuteStats> {
        private static final long serialVersionUID = 1L;

        @Override
        public MinuteAcc createAccumulator() {
            return new MinuteAcc();
        }

        @Override
        public MinuteAcc add(GenericRecord rec, MinuteAcc acc) {
            Double t = AvroSerde.optNum(rec, "temperature");
            if (t != null) {
                acc.sumTemp += t;
                acc.tempN++;
            }
            Double v = AvroSerde.optNum(rec, "vibration");
            if (v != null) {
                acc.sumVib += v;
                acc.vibN++;
            }
            Double p = AvroSerde.optNum(rec, "pressure");
            if (p != null) {
                acc.sumPress += p;
                acc.pressN++;
            }
            if (acc.deviceId == null) {
                acc.deviceId = AvroSerde.str(rec, "device_id");
                acc.region = AvroSerde.str(rec, "region");
            }
            return acc;
        }

        @Override
        public MinuteStats getResult(MinuteAcc acc) {
            MinuteStats stats = new MinuteStats();
            stats.deviceId = acc.deviceId;
            stats.region = acc.region;
            stats.avgTemp = acc.tempN > 0 ? acc.sumTemp / acc.tempN : Double.NaN;
            stats.avgVib = acc.vibN > 0 ? acc.sumVib / acc.vibN : Double.NaN;
            stats.avgPress = acc.pressN > 0 ? acc.sumPress / acc.pressN : Double.NaN;
            return stats;
        }

        @Override
        public MinuteAcc merge(MinuteAcc a, MinuteAcc b) {
            a.sumTemp += b.sumTemp; a.tempN += b.tempN;
            a.sumVib += b.sumVib; a.vibN += b.vibN;
            a.sumPress += b.sumPress; a.pressN += b.pressN;
            if (a.deviceId == null) {
                a.deviceId = b.deviceId;
                a.region = b.region;
            }
            return a;
        }
    }

    /** Attach the event-time window start to the aggregate result. */
    static final class StampWindowStart
            extends ProcessWindowFunction<MinuteStats, MinuteStats, String, TimeWindow> {
        private static final long serialVersionUID = 1L;

        @Override
        public void process(String key, Context ctx, Iterable<MinuteStats> elements,
                Collector<MinuteStats> out) {
            for (MinuteStats stats : elements) {
                stats.windowStart = ctx.window().getStart();
                out.collect(stats);
            }
        }
    }

    static boolean rising(MinuteStats prev, MinuteStats next) {
        return !Double.isNaN(prev.avgTemp) && !Double.isNaN(next.avgTemp)
                && !Double.isNaN(prev.avgVib) && !Double.isNaN(next.avgVib)
                && !Double.isNaN(prev.avgPress) && !Double.isNaN(next.avgPress)
                && next.avgTemp > prev.avgTemp
                && next.avgVib > prev.avgVib
                && next.avgPress > prev.avgPress;
    }

    static Pattern<MinuteStats, ?> equipmentPattern() {
        return Pattern.<MinuteStats>begin("w1")
                .where(new SimpleCondition<MinuteStats>() {
                    @Override
                    public boolean filter(MinuteStats s) {
                        return !Double.isNaN(s.avgTemp);
                    }
                })
                .followedBy("w2")
                .where(new IterativeCondition<MinuteStats>() {
                    @Override
                    public boolean filter(MinuteStats s, Context<MinuteStats> ctx)
                            throws Exception {
                        MinuteStats prev = ctx.getEventsForPattern("w1").iterator().next();
                        return s.windowStart == prev.windowStart + 60_000L && rising(prev, s);
                    }
                })
                .followedBy("w3")
                .where(new IterativeCondition<MinuteStats>() {
                    @Override
                    public boolean filter(MinuteStats s, Context<MinuteStats> ctx)
                            throws Exception {
                        MinuteStats prev = ctx.getEventsForPattern("w2").iterator().next();
                        return s.windowStart == prev.windowStart + 60_000L && rising(prev, s);
                    }
                })
                // Bound partial matches: without .within(), a device whose
                // degradation never completes retains w1/w2 state forever
                // (unbounded CEP state growth).
                .within(Time.minutes(10));
    }

    static final class EquipmentAlert implements PatternSelectFunction<MinuteStats, GenericRecord> {
        private final AvroSerde.SchemaRef alertSchema;
        private final ObjectMapper json = new ObjectMapper();

        EquipmentAlert(AvroSerde.SchemaRef alertSchema) {
            this.alertSchema = alertSchema;
        }

        @Override
        public GenericRecord select(Map<String, List<MinuteStats>> match) throws Exception {
            MinuteStats w3 = match.get("w3").get(match.get("w3").size() - 1);
            MinuteStats w2 = match.get("w2").get(match.get("w2").size() - 1);
            MinuteStats w1 = match.get("w1").get(match.get("w1").size() - 1);

            List<Map<String, Object>> windows = new ArrayList<>();
            for (MinuteStats w : new MinuteStats[]{w1, w2, w3}) {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("window_start", w.windowStart);
                entry.put("avg_temperature", round(w.avgTemp));
                entry.put("avg_vibration", round(w.avgVib));
                entry.put("avg_pressure", round(w.avgPress));
                windows.add(entry);
            }
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("pattern", "equipment");
            details.put("windows", windows);

            GenericRecord alert = new GenericData.Record(alertSchema.get());
            alert.put("alert_id", "alr_" + UUID.randomUUID());
            alert.put("anomaly_type", "PREDICTED_EQUIPMENT_FAILURE");
            alert.put("severity", "high");
            alert.put("entity_type", "device");
            alert.put("entity_id", w3.deviceId);
            alert.put("region", w3.region);
            alert.put("score", null);
            alert.put("details", json.writeValueAsString(details));
            alert.put("event_time", w3.windowStart + 60_000L);
            alert.put("detected_at", System.currentTimeMillis());
            return alert;
        }

        private double round(double v) {
            return Math.round(v * 1000.0) / 1000.0;
        }
    }
}
