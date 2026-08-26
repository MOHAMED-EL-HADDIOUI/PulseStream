package io.pulsestream.flink;

import java.util.HashMap;
import java.util.Map;

/**
 * Tiny argument parser for the fixed CLI contract used by
 * scripts/submit_flink_jobs.py:
 *
 *   --bootstrap kafka:9092
 *   --registry http://schema-registry:8080
 *   --checkpoint-dir file:///opt/flink/checkpoints
 *   --postgres-url jdbc:postgresql://postgres:5432/pulsestream
 *   --postgres-user pulse
 *   --postgres-password pulse
 *   --minio-endpoint http://minio:9000
 *   --warehouse s3://pulse-stream/warehouse
 *   --s3-access-key pulsestream
 *   --s3-secret-key pulsestream-secret
 *
 * Every flag is `--name value`. Unknown flags are ignored; missing flags
 * fall back to sensible compose-network defaults so a job can also be started
 * from the Flink UI without arguments.
 */
public final class Cli {

    private final Map<String, String> values = new HashMap<>();

    private Cli(String[] args) {
        for (int i = 0; i < args.length - 1; i++) {
            String arg = args[i];
            if (arg != null && arg.startsWith("--")) {
                values.put(arg.substring(2), args[i + 1]);
                i++;
            }
        }
    }

    public static Cli parse(String[] args) {
        return new Cli(args == null ? new String[0] : args);
    }

    public String get(String name, String fallback) {
        String v = values.get(name);
        return v == null || v.isEmpty() ? fallback : v;
    }

    // ---- typed accessors for the fixed flag set -------------------------
    public String bootstrap() {
        return get("bootstrap", "kafka:9092");
    }

    public String registry() {
        return get("registry", "http://schema-registry:8080");
    }

    public String checkpointDir() {
        return get("checkpoint-dir", "file:///opt/flink/checkpoints");
    }

    public String postgresUrl() {
        return get("postgres-url", "jdbc:postgresql://postgres:5432/pulsestream");
    }

    public String postgresUser() {
        return get("postgres-user", "pulse");
    }

    public String postgresPassword() {
        return get("postgres-password", "pulse");
    }

    public String minioEndpoint() {
        return get("minio-endpoint", "http://minio:9000");
    }

    public String warehouse() {
        return get("warehouse", "s3://pulse-stream/warehouse");
    }

    public String s3AccessKey() {
        return get("s3-access-key", "pulsestream");
    }

    public String s3SecretKey() {
        return get("s3-secret-key", "pulsestream-secret");
    }
}
