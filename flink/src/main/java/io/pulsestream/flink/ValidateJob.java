package io.pulsestream.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * flink-validate: schema + data-quality gate for the raw sensor lane.
 *
 * Reads Confluent-framed Avro from raw.events, decodes against the writer
 * schema resolved from the Schema Registry, deduplicates on event_id (keyed
 * state, 10 min TTL), validates required fields, plausible ranges and event
 * time. Valid events are re-emitted as the latest Event schema on
 * validated.events (keyed by device_id); every failure goes to
 * dead-letter.events as a DeadLetterRecord.
 */
public final class ValidateJob {

    static final String SOURCE_TOPIC = Topics.RAW_EVENTS;
    static final String GROUP_ID = "flink-validate";

    static final String STAGE_SCHEMA = "schema";
    static final String STAGE_QUALITY = "quality";

    public static void main(String[] args) throws Exception {
        Cli cli = Cli.parse(args);
        RegistryClient registry = new RegistryClient(cli.registry());

        // Produce with the latest schema registered for the output subjects
        // (Event v2 for validated.events, DeadLetterRecord v1 for the DLQ).
        Schema eventSchema = registry.latestSchema(Topics.subjectFor(Topics.VALIDATED_EVENTS));
        int eventSchemaId = registry.latestSchemaId(Topics.subjectFor(Topics.VALIDATED_EVENTS));
        Schema dlqSchema = registry.latestSchema(Topics.subjectFor(Topics.DEAD_LETTER));
        int dlqSchemaId = registry.latestSchemaId(Topics.subjectFor(Topics.DEAD_LETTER));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Avro records cross operator boundaries (keyBy/union) via Kryo; register
        // the Avro-aware codecs or the shuffle dies on Schema$Field.reserved.
        AvroSerde.registerAvroKryo(env);
        env.setParallelism(2);
        env.enableCheckpointing(10_000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage(cli.checkpointDir());
        env.setRestartStrategy(
                RestartStrategies.fixedDelayRestart(Integer.MAX_VALUE, 10_000L));

        KafkaSource<byte[]> source = KafkaSource.<byte[]>builder()
                .setBootstrapServers(cli.bootstrap())
                .setGroupId(GROUP_ID)
                .setTopics(SOURCE_TOPIC)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new AvroSerde.BytesDeserializer())
                .build();

        SingleOutputStreamOperator<GenericRecord> valid = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), SOURCE_TOPIC)
                .process(new DecodeAndValidate(registry,
                        new AvroSerde.SchemaRef(eventSchema.toString()),
                        new AvroSerde.SchemaRef(dlqSchema.toString())));
        DataStream<GenericRecord> badRecords = valid.getSideOutput(DecodeAndValidate.DLQ);

        SingleOutputStreamOperator<GenericRecord> deduped = valid
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<GenericRecord>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                                .withTimestampAssigner((rec, ts) -> AvroSerde.lng(rec, "timestamp"))
                                .withIdleness(Duration.ofMinutes(1)))
                .keyBy(rec -> AvroSerde.str(rec, "event_id"))
                .process(new Dedup(new AvroSerde.SchemaRef(dlqSchema.toString())));
        DataStream<GenericRecord> duplicates = deduped.getSideOutput(Dedup.DLQ);

        // Valid lane -> validated.events, keyed by device_id.
        // EXACTLY_ONCE: transactional producer commits on checkpoint; the
        // transactional id prefix must be stable across restarts and unique
        // per sink (downstream consumers use isolation.level=read_committed).
        KafkaSink<GenericRecord> validatedSink = KafkaSink.<GenericRecord>builder()
                .setBootstrapServers(cli.bootstrap())
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(Topics.VALIDATED_EVENTS)
                                .setKeySerializationSchema(new KeySerializer("device_id"))
                                .setValueSerializationSchema(
                                        new ValueSerializer(eventSchema, eventSchemaId))
                                .build())
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("pulsestream-validate-validated-")
                .build();
        deduped.sinkTo(validatedSink).name("validated.events");

        // Dead-letter lane (validation failures + duplicates).
        KafkaSink<GenericRecord> dlqSink = KafkaSink.<GenericRecord>builder()
                .setBootstrapServers(cli.bootstrap())
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(Topics.DEAD_LETTER)
                                .setValueSerializationSchema(
                                        new ValueSerializer(dlqSchema, dlqSchemaId))
                                .build())
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("pulsestream-validate-dlq-")
                .build();
        badRecords.union(duplicates).sinkTo(dlqSink).name("dead-letter.events");

        env.execute("ValidateJob");
    }

    // ------------------------------------------------------------------
    // decode + validate
    // ------------------------------------------------------------------
    static final class DecodeAndValidate extends ProcessFunction<byte[], GenericRecord> {
        static final OutputTag<GenericRecord> DLQ =
                new OutputTag<>("dead-letter", TypeInformation.of(GenericRecord.class));

        private static final String[] REQUIRED_FIELDS =
                {"event_id", "event_type", "device_id", "timestamp"};
        private static final Object[][] RANGES = {
                {"temperature", -50.0, 150.0},
                {"humidity", 0.0, 100.0},
                {"vibration", 0.0, 50.0},
                {"pressure", 80.0, 120.0},
        };

        private final RegistryClient registry;
        private final AvroSerde.SchemaRef eventSchema;
        private final AvroSerde.SchemaRef dlqSchema;
        private transient ObjectMapper json;

        DecodeAndValidate(RegistryClient registry, AvroSerde.SchemaRef eventSchema,
                AvroSerde.SchemaRef dlqSchema) {
            this.registry = registry;
            this.eventSchema = eventSchema;
            this.dlqSchema = dlqSchema;
        }

        @Override
        public void open(Configuration parameters) {
            json = new ObjectMapper();
        }

        @Override
        public void processElement(byte[] payload, Context ctx, Collector<GenericRecord> out) {
            AvroSerde.FramedPayload framed;
            try {
                framed = AvroSerde.unframe(payload);
            } catch (Exception e) {
                ctx.output(DLQ, deadLetter(STAGE_SCHEMA, "MALFORMED_PAYLOAD",
                        details("error", e.getMessage()),
                        AvroSerde.payloadString(payload), null));
                return;
            }

            Schema writerSchema;
            try {
                writerSchema = registry.schemaById(framed.schemaId);
            } catch (Exception e) {
                ctx.output(DLQ, deadLetter(STAGE_SCHEMA, "SCHEMA_DESERIALIZATION_ERROR",
                        details("schema_id", framed.schemaId, "error", e.getMessage()),
                        AvroSerde.payloadString(payload), null));
                return;
            }

            GenericRecord record;
            try {
                GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(writerSchema);
                record = reader.read(null,
                        DecoderFactory.get().binaryDecoder(framed.body, null));
            } catch (Exception e) {
                ctx.output(DLQ, deadLetter(STAGE_SCHEMA, "SCHEMA_DESERIALIZATION_ERROR",
                        details("schema_id", framed.schemaId, "error", e.getMessage()),
                        AvroSerde.payloadString(payload), null));
                return;
            }

            String payloadJson = AvroSerde.recordToJson(record, json);
            String key = AvroSerde.str(record, "device_id");

            // required fields
            for (String field : REQUIRED_FIELDS) {
                Schema.Field f = record.getSchema().getField(field);
                Object v = f == null ? null : record.get(field);
                if (v == null || (v instanceof CharSequence && v.toString().isEmpty())) {
                    ctx.output(DLQ, deadLetter(STAGE_QUALITY, "MISSING_REQUIRED_FIELD",
                            details("field", field), payloadJson, key));
                    return;
                }
            }

            // plausible ranges
            for (Object[] spec : RANGES) {
                String field = (String) spec[0];
                double min = (Double) spec[1];
                double max = (Double) spec[2];
                Double v = AvroSerde.optNum(record, field);
                if (v != null && (v < min || v > max)) {
                    ctx.output(DLQ, deadLetter(STAGE_QUALITY, "OUT_OF_RANGE",
                            details("field", field, "value", v, "min", min, "max", max),
                            payloadJson, key));
                    return;
                }
            }

            // future timestamps (> now + 60s)
            long ts = AvroSerde.lng(record, "timestamp");
            long now = System.currentTimeMillis();
            if (ts > now + 60_000L) {
                ctx.output(DLQ, deadLetter(STAGE_QUALITY, "FUTURE_TIMESTAMP",
                        details("timestamp", ts, "now", now, "skew_ms", ts - now),
                        payloadJson, key));
                return;
            }

            // valid: re-shape onto the output schema (v1 -> v2 evolution)
            try {
                out.collect(copyToSchema(record, eventSchema.get()));
            } catch (Exception e) {
                ctx.output(DLQ, deadLetter(STAGE_SCHEMA, "SCHEMA_VIOLATION",
                        details("error", e.getMessage()), payloadJson, key));
            }
        }

        private GenericRecord copyToSchema(GenericRecord record, Schema target) {
            GenericRecord out = new org.apache.avro.generic.GenericData.Record(target);
            for (Schema.Field f : target.getFields()) {
                Schema.Field src = record.getSchema().getField(f.name());
                out.put(f.pos(), src == null ? null : record.get(src.pos()));
            }
            return out;
        }

        private GenericRecord deadLetter(String stage, String reason, String detailsJson,
                String payloadJson, String originalKey) {
            GenericRecord dlq = new org.apache.avro.generic.GenericData.Record(dlqSchema.get());
            dlq.put("dlq_id", "dlq_" + UUID.randomUUID());
            dlq.put("source_topic", SOURCE_TOPIC);
            dlq.put("original_key", originalKey);
            dlq.put("failure_stage", stage);
            dlq.put("failure_reason", reason);
            dlq.put("details", detailsJson);
            dlq.put("payload", payloadJson);
            dlq.put("failed_at", System.currentTimeMillis());
            return dlq;
        }

        private String details(Object... kv) {
            Map<String, Object> m = new LinkedHashMap<>();
            for (int i = 0; i + 1 < kv.length; i += 2) {
                m.put(String.valueOf(kv[i]), kv[i + 1]);
            }
            try {
                return json.writeValueAsString(m);
            } catch (Exception e) {
                return m.toString();
            }
        }
    }

    // ------------------------------------------------------------------
    // stateful dedup on event_id (TTL 10 min)
    // ------------------------------------------------------------------
    static final class Dedup extends KeyedProcessFunction<String, GenericRecord, GenericRecord> {
        static final OutputTag<GenericRecord> DLQ =
                new OutputTag<>("duplicates", TypeInformation.of(GenericRecord.class));

        private final AvroSerde.SchemaRef dlqSchema;
        private transient ValueState<Long> seen;
        private transient ObjectMapper json;

        Dedup(AvroSerde.SchemaRef dlqSchema) {
            this.dlqSchema = dlqSchema;
        }

        @Override
        public void open(Configuration parameters) {
            ValueStateDescriptor<Long> descriptor =
                    new ValueStateDescriptor<>("seen-event-id", Long.class);
            StateTtlConfig ttl = StateTtlConfig
                    .newBuilder(Time.minutes(10))
                    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                    .build();
            descriptor.enableTimeToLive(ttl);
            seen = getRuntimeContext().getState(descriptor);
            json = new ObjectMapper();
        }

        @Override
        public void processElement(GenericRecord record, Context ctx,
                Collector<GenericRecord> out) throws Exception {
            if (seen.value() != null) {
                GenericRecord dlq = new org.apache.avro.generic.GenericData.Record(dlqSchema.get());
                dlq.put("dlq_id", "dlq_" + UUID.randomUUID());
                dlq.put("source_topic", SOURCE_TOPIC);
                dlq.put("original_key", AvroSerde.str(record, "device_id"));
                dlq.put("failure_stage", STAGE_QUALITY);
                dlq.put("failure_reason", "DUPLICATE_EVENT");
                dlq.put("details", details("event_id", AvroSerde.str(record, "event_id"),
                        "first_seen_ts", seen.value()));
                dlq.put("payload", AvroSerde.recordToJson(record, json));
                dlq.put("failed_at", System.currentTimeMillis());
                ctx.output(DLQ, dlq);
                return;
            }
            seen.update(AvroSerde.lng(record, "timestamp"));
            out.collect(record);
        }

        private String details(Object... kv) {
            Map<String, Object> m = new LinkedHashMap<>();
            for (int i = 0; i + 1 < kv.length; i += 2) {
                m.put(String.valueOf(kv[i]), kv[i + 1]);
            }
            try {
                return json.writeValueAsString(m);
            } catch (Exception e) {
                return m.toString();
            }
        }
    }

    // ------------------------------------------------------------------
    // Kafka key/value serializers (Confluent framing)
    // ------------------------------------------------------------------
    static final class KeySerializer implements SerializationSchema<GenericRecord> {
        private final String field;

        KeySerializer(String field) {
            this.field = field;
        }

        @Override
        public byte[] serialize(GenericRecord record) {
            String key = AvroSerde.str(record, field);
            return key == null ? null : key.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        }
    }

    static final class ValueSerializer implements SerializationSchema<GenericRecord> {
        private static final Logger LOG = LoggerFactory.getLogger(ValueSerializer.class);
        private final int schemaId;

        ValueSerializer(Schema schema, int schemaId) {
            this.schemaId = schemaId;
        }

        @Override
        public byte[] serialize(GenericRecord record) {
            try {
                return AvroSerde.encode(record, schemaId);
            } catch (IOException e) {
                // Returning null drops the record instead of crashing the job
                // loop; the failure is logged with enough context to trace.
                LOG.error("avro encode failed for entity key; dropping record: {}", e.getMessage());
                return null;
            }
        }
    }
}
