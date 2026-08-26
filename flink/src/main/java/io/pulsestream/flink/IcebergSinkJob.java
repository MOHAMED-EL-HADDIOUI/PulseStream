package io.pulsestream.flink;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * flink-sink: lands the validated sensor events and the raw transaction /
 * log lanes into Iceberg bronze tables via Flink Table API SQL.
 *
 * Sources are Kafka tables using the 'avro-confluent' format against the
 * Schema Registry (subject = topic-name strategy). The Iceberg catalog is a
 * JDBC catalog (Postgres) with an S3FileIO warehouse on MinIO. The three
 * INSERT INTO statements are submitted as a single StatementSet so they run
 * as one job graph.
 */
public final class IcebergSinkJob {

    public static void main(String[] args) throws Exception {
        Cli cli = Cli.parse(args);
        String bootstrap = cli.bootstrap();
        // The Table API avro-confluent format uses the registry URL verbatim
        // (it has no fallback probe like RegistryClient). Apicurio only serves
        // the Confluent API under /apis/ccompat/v6, so resolve the base with
        // the compat prefix here — otherwise every schema-id lookup 404s.
        String registry = new RegistryClient(cli.registry()).compatBaseUrl();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        env.enableCheckpointing(10_000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage(cli.checkpointDir());
        env.setRestartStrategy(
                RestartStrategies.fixedDelayRestart(Integer.MAX_VALUE, 10_000L));

        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        Configuration conf = tEnv.getConfig().getConfiguration();
        conf.set(PipelineOptions.NAME, "IcebergSinkJob");

        // Register the Postgres JDBC driver explicitly: DriverManager only
        // serves callers whose classloader can *see* the driver class, and
        // relying on SPI alone failed here ("No suitable driver found") when
        // Iceberg's JdbcClientPool was loaded by a different classloader than
        // the user jar's driver. Class.forName from *this* class guarantees a
        // driver visible to DriverManager exists in the user classloader.
        Class.forName("org.postgresql.Driver");

        // ------------------------------------------------------------------
        // Iceberg catalog: JDBC catalog on Postgres + S3FileIO on MinIO
        // ------------------------------------------------------------------
        // NB: Iceberg 1.5.2's FlinkCatalogFactory only accepts hive|hadoop|rest
        // for `catalog-type`; any other implementation must be selected through
        // `catalog-impl`, with credentials passed as jdbc.user / jdbc.password.
        // `jdbc-impl-class` makes Iceberg Class.forName() the driver as well —
        // both paths converge on the user jar's shaded Postgres driver.
        tEnv.executeSql("CREATE CATALOG `iceberg` WITH ("
                + "'type' = 'iceberg',"
                + "'catalog-impl' = 'org.apache.iceberg.jdbc.JdbcCatalog',"
                + "'uri' = '" + cli.postgresUrl() + "',"
                + "'jdbc-impl-class' = 'org.postgresql.Driver',"
                + "'jdbc.user' = '" + cli.postgresUser() + "',"
                + "'jdbc.password' = '" + cli.postgresPassword() + "',"
                + "'warehouse' = '" + cli.warehouse() + "',"
                + "'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',"
                // client.region: the AWS SDK v2 resolves a signing region even
                // for endpoint-overridden (MinIO) clients — without it the S3
                // client build fails with "Unable to load region from any of
                // the providers in the chain". us-east-1 is the standard
                // placeholder for MinIO.
                + "'client.region' = 'us-east-1',"
                + "'s3.endpoint' = '" + cli.minioEndpoint() + "',"
                + "'s3.path-style-access' = 'true',"
                + "'s3.access-key-id' = '" + cli.s3AccessKey() + "',"
                + "'s3.secret-access-key' = '" + cli.s3SecretKey() + "'"
                + ")");

        tEnv.executeSql("CREATE DATABASE IF NOT EXISTS `iceberg`.`bronze`");

        // ------------------------------------------------------------------
        // Kafka source tables (avro-confluent, topic-name-strategy subjects)
        // ------------------------------------------------------------------
        tEnv.executeSql("CREATE TABLE IF NOT EXISTS `validated_events` ("
                + "  event_id STRING,"
                + "  event_type STRING,"
                + "  device_id STRING,"
                + "  `timestamp` TIMESTAMP(3),"
                + "  temperature DOUBLE,"
                + "  humidity DOUBLE,"
                + "  vibration DOUBLE,"
                + "  pressure DOUBLE,"
                + "  status STRING,"
                + "  firmware_version STRING,"
                + "  battery_level DOUBLE,"
                + "  kafka_topic STRING METADATA FROM 'topic' VIRTUAL,"
                + "  kafka_partition INT METADATA FROM 'partition' VIRTUAL,"
                + "  kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL"
                + ") WITH ("
                + "  'connector' = 'kafka',"
                + "  'topic' = '" + Topics.VALIDATED_EVENTS + "',"
                + "  'properties.bootstrap.servers' = '" + bootstrap + "',"
                + "  'properties.group.id' = 'flink-sink',"
                + "  'scan.startup.mode' = 'earliest-offset',"
                + "  'format' = 'avro-confluent',"
                + "  'avro-confluent.url' = '" + registry + "',"
                + "  'avro-confluent.schema-registry.subject' = '"
                + Topics.subjectFor(Topics.VALIDATED_EVENTS) + "'"
                + ")");

        tEnv.executeSql("CREATE TABLE IF NOT EXISTS `raw_transactions` ("
                + "  transaction_id STRING,"
                + "  customer_id STRING,"
                + "  amount DOUBLE,"
                + "  currency STRING,"
                + "  status STRING,"
                + "  payment_method STRING,"
                + "  country STRING,"
                + "  `timestamp` TIMESTAMP(3)"
                + ") WITH ("
                + "  'connector' = 'kafka',"
                + "  'topic' = '" + Topics.RAW_TRANSACTIONS + "',"
                + "  'properties.bootstrap.servers' = '" + bootstrap + "',"
                + "  'properties.group.id' = 'flink-sink',"
                + "  'scan.startup.mode' = 'earliest-offset',"
                + "  'format' = 'avro-confluent',"
                + "  'avro-confluent.url' = '" + registry + "',"
                + "  'avro-confluent.schema-registry.subject' = '"
                + Topics.subjectFor(Topics.RAW_TRANSACTIONS) + "'"
                + ")");

        tEnv.executeSql("CREATE TABLE IF NOT EXISTS `raw_logs` ("
                + "  log_id STRING,"
                + "  service STRING,"
                + "  level STRING,"
                + "  message STRING,"
                + "  user_id STRING,"
                + "  country STRING,"
                + "  amount DOUBLE,"
                + "  latency_ms BIGINT,"
                + "  `timestamp` TIMESTAMP(3)"
                + ") WITH ("
                + "  'connector' = 'kafka',"
                + "  'topic' = '" + Topics.RAW_LOGS + "',"
                + "  'properties.bootstrap.servers' = '" + bootstrap + "',"
                + "  'properties.group.id' = 'flink-sink',"
                + "  'scan.startup.mode' = 'earliest-offset',"
                + "  'format' = 'avro-confluent',"
                + "  'avro-confluent.url' = '" + registry + "',"
                + "  'avro-confluent.schema-registry.subject' = '"
                + Topics.subjectFor(Topics.RAW_LOGS) + "'"
                + ")");

        // ------------------------------------------------------------------
        // Bronze sink tables (columns EXACTLY per docs/DATA_CONTRACTS.md §5)
        // ------------------------------------------------------------------
        tEnv.executeSql("CREATE TABLE IF NOT EXISTS `iceberg`.`bronze`.`raw_events` ("
                + "  event_id STRING,"
                + "  event_type STRING,"
                + "  device_id STRING,"
                + "  region STRING,"
                + "  event_time TIMESTAMP(3),"
                + "  temperature DOUBLE,"
                + "  humidity DOUBLE,"
                + "  vibration DOUBLE,"
                + "  pressure DOUBLE,"
                + "  status STRING,"
                + "  firmware_version STRING,"
                + "  battery_level DOUBLE,"
                + "  ingested_at TIMESTAMP(3),"
                + "  kafka_topic STRING,"
                + "  kafka_partition INT,"
                + "  kafka_offset BIGINT"
                + ") WITH ('format' = 'parquet')");

        tEnv.executeSql("CREATE TABLE IF NOT EXISTS `iceberg`.`bronze`.`raw_transactions` ("
                + "  transaction_id STRING,"
                + "  customer_id STRING,"
                + "  amount DOUBLE,"
                + "  currency STRING,"
                + "  status STRING,"
                + "  payment_method STRING,"
                + "  country STRING,"
                + "  event_time TIMESTAMP(3),"
                + "  ingested_at TIMESTAMP(3)"
                + ") WITH ('format' = 'parquet')");

        tEnv.executeSql("CREATE TABLE IF NOT EXISTS `iceberg`.`bronze`.`raw_logs` ("
                + "  log_id STRING,"
                + "  service STRING,"
                + "  level STRING,"
                + "  message STRING,"
                + "  user_id STRING,"
                + "  country STRING,"
                + "  amount DOUBLE,"
                + "  latency_ms BIGINT,"
                + "  event_time TIMESTAMP(3),"
                + "  ingested_at TIMESTAMP(3)"
                + ") WITH ('format' = 'parquet')");

        // ------------------------------------------------------------------
        // Three INSERTs in one job graph via StatementSet
        // ------------------------------------------------------------------
        StatementSet statementSet = tEnv.createStatementSet();
        statementSet.addInsertSql(
                "INSERT INTO `iceberg`.`bronze`.`raw_events` SELECT "
                        + "  event_id, event_type, device_id, "
                        + "  'UNKNOWN' AS region, "
                        + "  `timestamp` AS event_time, "
                        + "  temperature, humidity, vibration, pressure, status, "
                        + "  firmware_version, battery_level, "
                        + "  CURRENT_TIMESTAMP AS ingested_at, "
                        + "  kafka_topic, kafka_partition, kafka_offset "
                        + "FROM `validated_events`");
        statementSet.addInsertSql(
                "INSERT INTO `iceberg`.`bronze`.`raw_transactions` SELECT "
                        + "  transaction_id, customer_id, amount, currency, status, "
                        + "  payment_method, country, "
                        + "  `timestamp` AS event_time, "
                        + "  CURRENT_TIMESTAMP AS ingested_at "
                        + "FROM `raw_transactions`");
        statementSet.addInsertSql(
                "INSERT INTO `iceberg`.`bronze`.`raw_logs` SELECT "
                        + "  log_id, service, level, message, user_id, country, amount, "
                        + "  latency_ms, "
                        + "  `timestamp` AS event_time, "
                        + "  CURRENT_TIMESTAMP AS ingested_at "
                        + "FROM `raw_logs`");
        statementSet.execute();
    }

    private IcebergSinkJob() {
    }
}
