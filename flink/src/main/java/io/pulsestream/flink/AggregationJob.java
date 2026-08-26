package io.pulsestream.flink;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.WindowAssigner;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * flink-aggregate: 5 s / 5 m / 1 h tumbling event-time windows over
 * enriched.events, fanned out per (window, region) and per
 * (window, device) into WindowMetric rows on metrics.realtime, keyed by
 * the composed window_key.
 *
 * Metric names per the WindowMetric contract: avg_temperature,
 * avg_humidity, avg_vibration, event_count, error_count. Events admitted
 * via allowedLateness (5 min) are counted in WindowMetric.late_events on
 * the re-firing of the window.
 */
public final class AggregationJob {

    static final Time ALLOWED_LATENESS = Time.minutes(5);

    public static void main(String[] args) throws Exception {
        Cli cli = Cli.parse(args);
        RegistryClient registry = new RegistryClient(cli.registry());

        Schema metricSchema = registry.latestSchema(Topics.subjectFor(Topics.METRICS_REALTIME));
        int metricSchemaId = registry.latestSchemaId(Topics.subjectFor(Topics.METRICS_REALTIME));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Avro records cross operator boundaries (keyBy/union) via Kryo; register
        // the Avro-aware codecs or the shuffle dies on Schema$Field.reserved.
        AvroSerde.registerAvroKryo(env);
        env.setParallelism(2);
        env.enableCheckpointing(10_000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage(cli.checkpointDir());
        env.setRestartStrategy(
                RestartStrategies.fixedDelayRestart(Integer.MAX_VALUE, 10_000L));

        KafkaSource<GenericRecord> source = KafkaSource.<GenericRecord>builder()
                .setBootstrapServers(cli.bootstrap())
                .setGroupId("flink-aggregate")
                .setTopics(Topics.ENRICHED_EVENTS)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new AvroSerde.FramedDeserializer(registry))
                .build();

        DataStream<GenericRecord> events = env
                .fromSource(source,
                        WatermarkStrategy.<GenericRecord>forBoundedOutOfOrderness(
                                        Duration.ofSeconds(30))
                                .withTimestampAssigner((rec, ts) -> eventTimeOf(rec))
                                // An idle enriched.events must not stall watermarks.
                                .withIdleness(Duration.ofMinutes(1)),
                        Topics.ENRICHED_EVENTS)
                // Null-timestamp records would land in epoch-1970 windows and
                // vanish silently; drop them explicitly here.
                .filter(rec -> rec != null && rec.get("timestamp") != null)
                .name("drop-null-timestamps");

        KafkaSink<GenericRecord> sink = KafkaSink.<GenericRecord>builder()
                .setBootstrapServers(cli.bootstrap())
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(Topics.METRICS_REALTIME)
                                .setKeySerializationSchema(new WindowKeySerializer())
                                .setValueSerializationSchema(
                                        new ValidateJob.ValueSerializer(metricSchema, metricSchemaId))
                                .build())
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("pulsestream-aggregate-metrics-")
                .build();

        DataStream<GenericRecord> metrics5s = window(events, "5s",
                TumblingEventTimeWindows.of(Time.seconds(5)), new AvroSerde.SchemaRef(metricSchema.toString()));
        DataStream<GenericRecord> metrics5m = window(events, "5m",
                TumblingEventTimeWindows.of(Time.minutes(5)), new AvroSerde.SchemaRef(metricSchema.toString()));
        DataStream<GenericRecord> metrics1h = window(events, "1h",
                TumblingEventTimeWindows.of(Time.hours(1)), new AvroSerde.SchemaRef(metricSchema.toString()));
        DataStream<GenericRecord> all = metrics5s.union(metrics5m, metrics1h);

        all.sinkTo(sink).name("metrics.realtime");
        env.execute("AggregationJob");
    }

    /** Event time of the decoded record, used only for watermark assignment. */
    static long eventTimeOf(GenericRecord rec) {
        Object t = rec == null ? null : rec.get("timestamp");
        return t == null ? 0L : ((Number) t).longValue();
    }

    /**
     * One tumbling window size, keyed twice: per region (device_id = null)
     * and per device (device_id + region). allowedLateness keeps state for
     * 5 minutes so late elements still update the aggregate; re-firings are
     * detected via window state and their elements counted in late_events.
     */
    private static DataStream<GenericRecord> window(
            DataStream<GenericRecord> events, String windowSize,
            WindowAssigner<Object, TimeWindow> assigner, AvroSerde.SchemaRef metricSchema) {

        SingleOutputStreamOperator<GenericRecord> perRegion = events
                .keyBy(rec -> regionOf(rec))
                .window(assigner)
                .allowedLateness(ALLOWED_LATENESS)
                .aggregate(new WindowAgg(),
                        new EmitWindowMetrics(windowSize, false, metricSchema));

        SingleOutputStreamOperator<GenericRecord> perDevice = events
                .keyBy(rec -> AvroSerde.str(rec, "device_id"))
                .window(assigner)
                .allowedLateness(ALLOWED_LATENESS)
                .aggregate(new WindowAgg(),
                        new EmitWindowMetrics(windowSize, true, metricSchema));

        return perRegion.union(perDevice);
    }

    static String regionOf(GenericRecord rec) {
        String region = AvroSerde.str(rec, "region");
        return region == null ? "UNKNOWN" : region;
    }

    /** Contract key for metrics.realtime, composed from WindowMetric fields. */
    static String windowKey(String windowSize, long start, long end, String region, String deviceId) {
        return String.format("%s|%d|%d|%s|%s",
                windowSize, start, end, region, deviceId == null ? "*" : deviceId);
    }

    // ------------------------------------------------------------------
    // incremental aggregate over one window
    // ------------------------------------------------------------------
    static final class Acc implements Serializable {
        double sumTemp; long tempN;
        double sumHum; long humN;
        double sumVib; long vibN;
        long eventCount;
        long errorCount;
        String region;
    }

    static final class WindowAgg implements AggregateFunction<GenericRecord, Acc, Acc> {
        private static final long serialVersionUID = 1L;

        @Override
        public Acc createAccumulator() {
            return new Acc();
        }

        @Override
        public Acc add(GenericRecord rec, Acc acc) {
            Double t = AvroSerde.optNum(rec, "temperature");
            if (t != null) {
                acc.sumTemp += t;
                acc.tempN++;
            }
            Double h = AvroSerde.optNum(rec, "humidity");
            if (h != null) {
                acc.sumHum += h;
                acc.humN++;
            }
            Double v = AvroSerde.optNum(rec, "vibration");
            if (v != null) {
                acc.sumVib += v;
                acc.vibN++;
            }
            acc.eventCount++;
            if ("error".equals(AvroSerde.str(rec, "status"))) {
                acc.errorCount++;
            }
            if (acc.region == null) {
                acc.region = regionOf(rec);
            }
            return acc;
        }

        @Override
        public Acc getResult(Acc acc) {
            return acc;
        }

        @Override
        public Acc merge(Acc a, Acc b) {
            a.sumTemp += b.sumTemp; a.tempN += b.tempN;
            a.sumHum += b.sumHum; a.humN += b.humN;
            a.sumVib += b.sumVib; a.vibN += b.vibN;
            a.eventCount += b.eventCount;
            a.errorCount += b.errorCount;
            if (a.region == null) {
                a.region = b.region;
            }
            return a;
        }
    }

    // ------------------------------------------------------------------
    // window -> WindowMetric rows
    // ------------------------------------------------------------------
    static final class EmitWindowMetrics
            extends ProcessWindowFunction<Acc, GenericRecord, String, TimeWindow> {
        private static final long serialVersionUID = 1L;

        private final String windowSize;
        private final boolean perDevice;
        private final AvroSerde.SchemaRef metricSchema;

        EmitWindowMetrics(String windowSize, boolean perDevice, AvroSerde.SchemaRef metricSchema) {
            this.windowSize = windowSize;
            this.perDevice = perDevice;
            this.metricSchema = metricSchema;
        }

        @Override
        public void process(String key, Context ctx, Iterable<Acc> accumulators,
                Collector<GenericRecord> out) throws Exception {
            Acc acc = accumulators.iterator().next();
            long start = ctx.window().getStart();
            long end = ctx.window().getEnd();

            // allowedLateness re-fires the window; elements added since the
            // previous firing are counted as late_events.
            ValueState<Long> prevCount = ctx.windowState().getState(
                    new ValueStateDescriptor<>("prev-count", TypeInformation.of(Long.class)));
            Long previous = prevCount.value();
            long late = previous == null ? 0L : acc.eventCount - previous;
            prevCount.update(acc.eventCount);

            String region = perDevice ? acc.region : key;
            String deviceId = perDevice ? key : null;

            if (acc.tempN > 0) {
                emit(out, start, end, region, deviceId, "avg_temperature",
                        acc.sumTemp / acc.tempN, acc, late);
            }
            if (acc.humN > 0) {
                emit(out, start, end, region, deviceId, "avg_humidity",
                        acc.sumHum / acc.humN, acc, late);
            }
            if (acc.vibN > 0) {
                emit(out, start, end, region, deviceId, "avg_vibration",
                        acc.sumVib / acc.vibN, acc, late);
            }
            emit(out, start, end, region, deviceId, "event_count", acc.eventCount, acc, late);
            emit(out, start, end, region, deviceId, "error_count", acc.errorCount, acc, late);
        }

        private void emit(Collector<GenericRecord> out, long start, long end,
                String region, String deviceId, String metricName, double value,
                Acc acc, long late) {
            GenericRecord row = new GenericData.Record(metricSchema.get());
            row.put("window_start", start);
            row.put("window_end", end);
            row.put("window_size", windowSize);
            row.put("device_id", deviceId);
            row.put("region", region == null ? "UNKNOWN" : region);
            row.put("metric_name", metricName);
            row.put("metric_value", value);
            row.put("event_count", acc.eventCount);
            row.put("late_events", late);
            row.put("computed_at", System.currentTimeMillis());
            out.collect(row);
        }
    }

    // ------------------------------------------------------------------
    // Kafka key: the contract window_key (window_size|start|end|region|device)
    // ------------------------------------------------------------------
    static final class WindowKeySerializer implements SerializationSchema<GenericRecord> {
        private static final long serialVersionUID = 1L;

        @Override
        public byte[] serialize(GenericRecord rec) {
            String key = windowKey(
                    AvroSerde.str(rec, "window_size"),
                    AvroSerde.lng(rec, "window_start"),
                    AvroSerde.lng(rec, "window_end"),
                    AvroSerde.str(rec, "region"),
                    AvroSerde.str(rec, "device_id"));
            return key.getBytes(StandardCharsets.UTF_8);
        }
    }
}
