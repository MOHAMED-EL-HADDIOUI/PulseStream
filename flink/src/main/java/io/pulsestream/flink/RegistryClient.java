package io.pulsestream.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.avro.Schema;

/**
 * Minimal Confluent-compatible Schema Registry REST client (java.net.http).
 *
 * Supports the two endpoints the jobs need:
 *   GET /subjects/{subject}/versions/latest  -> {id, version, schema}
 *   GET /schemas/ids/{id}                    -> {schema}
 *
 * The local stack runs Apicurio with its Confluent-compatibility API under
 * {base}/apis/ccompat/v6 while scripts pass the bare registry base
 * (http://schema-registry:8080). We therefore try the ccompat path first and
 * transparently fall back to the bare base when the registry answers 404.
 *
 * Schemas are cached per schema-id and per subject so hot paths never hit
 * the network. The client is thread-safe.
 */
public final class RegistryClient implements java.io.Serializable {

    private static final long serialVersionUID = 1L;

    private final String base;
    private final ObjectMapper mapper = new ObjectMapper();
    private final transient HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    /** schema id -> Avro writer schema JSON. */
    private final Map<Integer, String> schemasById = new ConcurrentHashMap<>();
    /** subject -> latest schema JSON. */
    private final Map<String, String> latestBySubject = new ConcurrentHashMap<>();
    /** subject -> schema id used for producing. */
    private final Map<String, Integer> latestIdBySubject = new ConcurrentHashMap<>();

    /** which base path works for this registry: null until first request. */
    private volatile String resolvedPrefix;

    public RegistryClient(String base) {
        this.base = base == null ? "" : base.trim().replaceAll("/+$", "");
    }

    /** Parse + remember a schema JSON string; caller owns the cache entry. */
    private static Schema parse(String json) {
        return new Schema.Parser().parse(json);
    }

    // ------------------------------------------------------------------
    // public API
    // ------------------------------------------------------------------

    /** Latest registered schema for a subject. */
    public Schema latestSchema(String subject) {
        String cached = latestBySubject.get(subject);
        if (cached != null) {
            return parse(cached);
        }
        try {
            JsonNode resp = get(path("subjects/" + subject + "/versions/latest"));
            String json = resp.get("schema").asText();
            latestBySubject.put(subject, json);
            latestIdBySubject.put(subject, resp.get("id").asInt());
            return parse(json);
        } catch (Exception e) {
            throw new RegistryException("failed to fetch latest schema for subject "
                    + subject + ": " + e.getMessage(), e);
        }
    }

    /** Schema id of the latest version of a subject (for producing). */
    public int latestSchemaId(String subject) {
        Integer cached = latestIdBySubject.get(subject);
        if (cached != null) {
            return cached;
        }
        latestSchema(subject);
        return latestIdBySubject.get(subject);
    }

    /** Writer schema for a schema id read from Confluent framing. */
    public Schema schemaById(int id) {
        String cached = schemasById.get(id);
        if (cached != null) {
            return parse(cached);
        }
        try {
            JsonNode resp = get(path("schemas/ids/" + id));
            String json = resp.get("schema").asText();
            schemasById.put(id, json);
            return parse(json);
        } catch (Exception e) {
            throw new RegistryException("failed to fetch schema id " + id
                    + ": " + e.getMessage(), e);
        }
    }

    // ------------------------------------------------------------------
    // internals
    // ------------------------------------------------------------------

    private String prefix() {
        String prefix = resolvedPrefix;
        if (prefix == null) {
            // Apicurio exposes the Confluent API under /apis/ccompat/v6;
            // a real Confluent registry serves the bare path. Try ccompat
            // first, remember whichever answers.
            prefix = probe("/apis/ccompat/v6") ? "/apis/ccompat/v6" : "";
            resolvedPrefix = prefix;
        }
        return prefix;
    }

    private String path(String suffix) {
        return prefix() + "/" + suffix;
    }

    /**
     * Confluent-compatible base URL of the registry, including the
     * {@code /apis/ccompat/v6} prefix when the registry (Apicurio) requires it.
     * Callers that use the URL verbatim — e.g. the Table API
     * {@code avro-confluent} format, which unlike this client has no fallback
     * probe — must use this instead of the bare base.
     */
    public String compatBaseUrl() {
        return base + prefix();
    }

    private boolean probe(String prefix) {
        try {
            HttpRequest req = request(base + prefix + "/subjects");
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            return resp.statusCode() == 200;
        } catch (Exception e) {
            return false;
        }
    }

    private JsonNode get(String pathSuffix) throws Exception {
        HttpRequest req = request(base + pathSuffix);
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() == 404 && resolvedPrefix != null && !resolvedPrefix.isEmpty()) {
            // Registry may not serve ccompat after all; retry bare path once.
            resolvedPrefix = "";
            req = request(base + "/" + pathSuffix.split("/", 2)[1]);
            resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        }
        if (resp.statusCode() != 200) {
            throw new RegistryException("registry returned HTTP " + resp.statusCode()
                    + " for " + pathSuffix + ": " + truncate(resp.body()));
        }
        return mapper.readTree(resp.body());
    }

    private static HttpRequest request(String url) {
        return HttpRequest.newBuilder(URI.create(url))
                .header("Accept", "application/vnd.schemaregistry.v1+json")
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();
    }

    private static String truncate(String s) {
        if (s == null) {
            return "";
        }
        return s.length() <= 200 ? s : s.substring(0, 200) + "...";
    }

    /** Unchecked wrapper so Flink functions can throw cleanly. */
    public static final class RegistryException extends RuntimeException {
        public RegistryException(String message, Throwable cause) {
            super(message, cause);
        }

        public RegistryException(String message) {
            super(message);
        }
    }
}
