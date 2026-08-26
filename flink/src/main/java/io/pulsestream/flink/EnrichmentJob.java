package io.pulsestream.flink;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

/**
 * flink-enrich: joins validated events with the Postgres device registry.
 *
 * The dim_devices lookup is refreshed every 30 s over JDBC into a volatile
 * in-memory map (device_id -> region / device_type / firmware_version).
 * Unknown devices are enriched with region UNKNOWN — events are never
 * dropped by enrichment. Output: EnrichedEvent Avro on enriched.events,
 * keyed by device_id.
 */
public final class EnrichmentJob {

    static final long REFRESH_INTERVAL_MS = 30_000L;

    public static void main(String[] args) throws Exception {
        Cli cli = Cli.parse(args);
        RegistryClient registry = new RegistryClient(cli.registry());

        Schema outSchema = registry.latestSchema(Topics.subjectFor(Topics.ENRICHED_EVENTS));
        int outSchemaId = registry.latestSchemaId(Topics.subjectFor(Topics.ENRICHED_EVENTS));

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
                .setGroupId("flink-enrich")
                .setTopics(Topics.VALIDATED_EVENTS)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new AvroSerde.BytesDeserializer())
                .build();

        DataStream<GenericRecord> enriched = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), Topics.VALIDATED_EVENTS)
                .process(new Enrich(registry, new AvroSerde.SchemaRef(outSchema.toString()),
                        outSchemaId, cli.postgresUrl(), cli.postgresUser(),
                        cli.postgresPassword()));

        KafkaSink<GenericRecord> sink = KafkaSink.<GenericRecord>builder()
                .setBootstrapServers(cli.bootstrap())
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(Topics.ENRICHED_EVENTS)
                                .setKeySerializationSchema(new ValidateJob.KeySerializer("device_id"))
                                .setValueSerializationSchema(
                                        new ValidateJob.ValueSerializer(outSchema, outSchemaId))
                                .build())
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("pulsestream-enrich-enriched-")
                .build();
        enriched.sinkTo(sink).name("enriched.events");

        env.execute("EnrichmentJob");
    }

    // ------------------------------------------------------------------
    // lookup state
    // ------------------------------------------------------------------
    static final class DeviceInfo implements Serializable {
        final String region;
        final String deviceType;
        final String firmwareVersion;

        DeviceInfo(String region, String deviceType, String firmwareVersion) {
            this.region = region;
            this.deviceType = deviceType;
            this.firmwareVersion = firmwareVersion;
        }
    }

    static final class Enrich extends ProcessFunction<byte[], GenericRecord> {
        private static final long serialVersionUID = 1L;

        private final RegistryClient registry;
        private final AvroSerde.SchemaRef outSchema;
        private final int outSchemaId;
        private final String jdbcUrl;
        private final String jdbcUser;
        private final String jdbcPassword;

        /** Refreshed from Postgres at most every REFRESH_INTERVAL_MS;
         *  a failed refresh keeps the previous snapshot. */
        private volatile Map<String, DeviceInfo> dim = new HashMap<>();
        private volatile long dimFetchedAt = -1L;
        private transient ScheduledExecutorService refresher;

        Enrich(RegistryClient registry, AvroSerde.SchemaRef outSchema, int outSchemaId,
                String jdbcUrl, String jdbcUser, String jdbcPassword) {
            this.registry = registry;
            this.outSchema = outSchema;
            this.outSchemaId = outSchemaId;
            this.jdbcUrl = jdbcUrl;
            this.jdbcUser = jdbcUser;
            this.jdbcPassword = jdbcPassword;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            ensureDim();
        }

        @Override
        public void close() {
            if (refresher != null) {
                refresher.shutdownNow();
                refresher = null;
            }
        }

        /** Refreshes dim when stale; the first refresh arms a periodic daemon. */
        private synchronized void ensureDim() {
            long now = System.currentTimeMillis();
            if (dimFetchedAt >= 0 && now - dimFetchedAt < REFRESH_INTERVAL_MS) {
                return;
            }
            try {
                dim = refreshFromPostgres();
                dimFetchedAt = now;
            } catch (Exception e) {
                org.slf4j.LoggerFactory.getLogger(EnrichmentJob.class)
                        .warn("dim_devices refresh failed, keeping previous snapshot: {}",
                                e.getMessage());
            }
            if (refresher == null) {
                refresher = Executors.newSingleThreadScheduledExecutor(runnable -> {
                    Thread t = new Thread(runnable, "enrich-dim-refresh");
                    t.setDaemon(true);
                    return t;
                });
                refresher.scheduleAtFixedRate(this::ensureDim,
                        REFRESH_INTERVAL_MS, REFRESH_INTERVAL_MS, TimeUnit.MILLISECONDS);
            }
        }

        private Map<String, DeviceInfo> refreshFromPostgres() throws Exception {
            Map<String, DeviceInfo> next = new LinkedHashMap<>();
            String sql = "SELECT device_id, region, device_type, firmware_version FROM dim_devices";
            try (Connection conn = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword);
                    PreparedStatement stmt = conn.prepareStatement(sql);
                    ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    next.put(rs.getString(1), new DeviceInfo(
                            rs.getString(2),
                            rs.getString(3),
                            rs.getString(4)));
                }
            }
            return next;
        }

        @Override
        public void processElement(byte[] payload, Context ctx, Collector<GenericRecord> out)
                throws Exception {
            GenericRecord record = AvroSerde.decode(payload, registry);
            String deviceId = AvroSerde.str(record, "device_id");
            DeviceInfo info = deviceId == null ? null : dim.get(deviceId);
            String region = info != null ? info.region : "UNKNOWN";
            String deviceType = info != null ? info.deviceType : "UNKNOWN";
            // Prefer the firmware reported by the device itself (Event v2),
            // fall back to the registry row for v1-shaped records.
            String firmware = AvroSerde.str(record, "firmware_version");
            if (firmware == null && info != null) {
                firmware = info.firmwareVersion;
            }

            GenericRecord enriched = new GenericData.Record(outSchema.get());
            enriched.put("event_id", AvroSerde.str(record, "event_id"));
            enriched.put("event_type", AvroSerde.str(record, "event_type"));
            enriched.put("device_id", deviceId);
            enriched.put("region", region);
            enriched.put("device_type", deviceType);
            enriched.put("firmware_version", firmware);
            enriched.put("timestamp", AvroSerde.lng(record, "timestamp"));
            enriched.put("temperature", AvroSerde.optNum(record, "temperature"));
            enriched.put("humidity", AvroSerde.optNum(record, "humidity"));
            enriched.put("vibration", AvroSerde.optNum(record, "vibration"));
            enriched.put("pressure", AvroSerde.optNum(record, "pressure"));
            enriched.put("status", AvroSerde.str(record, "status"));
            enriched.put("ingested_at", System.currentTimeMillis());
            out.collect(enriched);
        }
    }
}
