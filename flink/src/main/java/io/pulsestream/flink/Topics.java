package io.pulsestream.flink;

/**
 * Topic names - single source of truth for the Flink jobs.
 * MUST mirror contracts/topics.yaml and shared.config.Topics exactly.
 */
public final class Topics {
    public static final String RAW_EVENTS = "raw.events";
    public static final String RAW_TRANSACTIONS = "raw.transactions";
    public static final String RAW_LOGS = "raw.logs";
    public static final String VALIDATED_EVENTS = "validated.events";
    public static final String ENRICHED_EVENTS = "enriched.events";
    public static final String METRICS_REALTIME = "metrics.realtime";
    public static final String ALERTS_ANOMALIES = "alerts.anomalies";
    public static final String DEAD_LETTER = "dead-letter.events";

    private Topics() {
    }

    /** Confluent topic-name strategy: raw.events -> raw.events-value */
    public static String subjectFor(String topic) {
        return topic + "-value";
    }
}
