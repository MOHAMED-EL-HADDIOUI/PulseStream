package io.pulsestream.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.TreeMap;
import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Confluent-framed Avro serde helpers for the PulseStream jobs.
 *
 * Wire format (docs/DATA_CONTRACTS.md §1): magic byte 0x00 + 4-byte
 * big-endian schema id + binary Avro. The decoder resolves the writer
 * schema through {@link RegistryClient#schemaById(int)}; producers frame
 * with the latest schema id of the target subject.
 */
public final class AvroSerde {

    /**
     * Register an Avro-aware Kryo codec for {@link GenericRecord} shuffles.
     *
     * Kryo's default FieldSerializer cannot round-trip Avro records: it walks
     * Schema$Field.reserved, an unmodifiable collection, and blows up on
     * deserialization with UnsupportedOperationException. Any job that
     * keyBy()s on a GenericRecord stream MUST call this after creating the
     * env (ValidateJob's dedup, AggregationJob's windows, CepJob's minute
     * windows) — without it the first network shuffle crashes the task in a
     * restart loop.
     */
    public static void registerAvroKryo(StreamExecutionEnvironment env) {
        env.registerTypeWithKryoSerializer(Schema.class, new SchemaKryoSerializer());
        env.registerTypeWithKryoSerializer(GenericData.Record.class,
                new GenericRecordKryoSerializer());
    }

    /**
     * Serializable holder for an Avro {@link Schema}. Avro {@code Schema}
     * instances are NOT {@link java.io.Serializable}; Flink serializes operator
     * closures at graph build time, so a naked {@code Schema} field makes the
     * whole closure fail with NotSerializableException. Cache the schema JSON
     * string instead and re-parse lazily on the receiving side.
     */
    public static final class SchemaRef implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        private final String json;
        private transient Schema parsed;

        public SchemaRef(String json) {
            this.json = json;
        }

        public Schema get() {
            Schema p = parsed;
            if (p == null) {
                p = new Schema.Parser().parse(json);
                parsed = p;
            }
            return p;
        }

        @Override
        public String toString() {
            return json;
        }
    }

    /**
     * Kryo codec for Avro {@link Schema}: round-trips through
     * {@code toString()} + {@code Schema.Parser} instead of Kryo's default
     * FieldSerializer, which walks the unmodifiable {@code Schema$Field.reserved}
     * collection and throws UnsupportedOperationException on deserialization.
     */
    public static final class SchemaKryoSerializer
            extends com.esotericsoftware.kryo.Serializer<Schema>
            implements java.io.Serializable {
        private static final long serialVersionUID = 1L;

        @Override
        public void write(Kryo kryo, Output output, Schema schema) {
            output.writeString(schema.toString());
        }

        @Override
        public Schema read(Kryo kryo, Input input, Class<Schema> type) {
            return new Schema.Parser().parse(input.readString());
        }
    }

    /**
     * Kryo codec for {@link GenericData.Record}: round-trips through Avro's own
     * binary encoding so the embedded schema is reconstructed via the parser
     * (never via reflection into its internals). Fully self-contained — it
     * writes/reads the schema JSON string inline rather than delegating to
     * Kryo's dispatch, which would resolve a different serializer on the write
     * side (record.getSchema() is a Schema$RecordSchema subclass) than on the
     * read side and corrupt the stream. Stateless + Serializable, as required
     * by {@code registerTypeWithKryoSerializer} (shipped to every TaskManager).
     */
    public static final class GenericRecordKryoSerializer
            extends com.esotericsoftware.kryo.Serializer<GenericRecord>
            implements java.io.Serializable {
        private static final long serialVersionUID = 1L;

        @Override
        public void write(Kryo kryo, Output output, GenericRecord record) {
            try {
                // Schema JSON first, then a length-delimited Avro binary body;
                // read() reverses this order exactly. Delimiting matters: the
                // BinaryDecoder buffers, so it must never see a streaming view
                // of the Kryo buffer.
                output.writeString(record.getSchema().toString());
                GenericDatumWriter<GenericRecord> writer =
                        new GenericDatumWriter<>(record.getSchema());
                ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(buffer, null);
                writer.write(record, encoder);
                encoder.flush();
                byte[] body = buffer.toByteArray();
                output.writeInt(body.length, true);
                output.writeBytes(body);
            } catch (IOException e) {
                throw new RuntimeException("kryo write of avro record failed", e);
            }
        }

        @Override
        public GenericRecord read(Kryo kryo, Input input, Class<GenericRecord> type) {
            try {
                Schema schema = new Schema.Parser().parse(input.readString());
                int length = input.readInt(true);
                byte[] body = new byte[length];
                input.readBytes(body);
                GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(schema);
                return reader.read(null,
                        DecoderFactory.get().binaryDecoder(body, 0, length, null));
            } catch (IOException e) {
                throw new RuntimeException("kryo read of avro record failed", e);
            }
        }
    }

    private AvroSerde() {
    }

    // ------------------------------------------------------------------
    // wire format
    // ------------------------------------------------------------------

    /** Strip the Confluent frame and return (schemaId, avro bytes). */
    public static FramedPayload unframe(byte[] message) throws AvroFrameException {
        if (message == null || message.length < 5) {
            throw new AvroFrameException("payload shorter than the 5-byte Confluent frame");
        }
        if (message[0] != 0x00) {
            throw new AvroFrameException(String.format(
                    "bad magic byte 0x%02x (expected 0x00)", message[0]));
        }
        int schemaId = ((message[1] & 0xff) << 24)
                | ((message[2] & 0xff) << 16)
                | ((message[3] & 0xff) << 8)
                | (message[4] & 0xff);
        byte[] body = new byte[message.length - 5];
        System.arraycopy(message, 5, body, 0, body.length);
        return new FramedPayload(schemaId, body);
    }

    /** Add the Confluent frame around an Avro-encoded record. */
    public static byte[] frame(int schemaId, byte[] avroBody) {
        byte[] out = new byte[avroBody.length + 5];
        out[0] = 0x00;
        out[1] = (byte) (schemaId >>> 24);
        out[2] = (byte) (schemaId >>> 16);
        out[3] = (byte) (schemaId >>> 8);
        out[4] = (byte) schemaId;
        System.arraycopy(avroBody, 0, out, 5, avroBody.length);
        return out;
    }

    /** Decode a Confluent-framed message with the writer schema from the registry. */
    public static GenericRecord decode(byte[] message, RegistryClient registry) throws Exception {
        FramedPayload framed = unframe(message);
        Schema schema = registry.schemaById(framed.schemaId);
        GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(schema);
        return reader.read(null, DecoderFactory.get().binaryDecoder(framed.body, null));
    }

    /** Encode a record with its own schema and frame it with the given schema id. */
    public static byte[] encode(GenericRecord record, int schemaId) throws IOException {
        GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(record.getSchema());
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(buffer, null);
        writer.write(record, encoder);
        encoder.flush();
        return frame(schemaId, buffer.toByteArray());
    }

    // ------------------------------------------------------------------
    // field access
    // ------------------------------------------------------------------

    /**
     * Avro field value as a plain Java value (String, Double, Long, Boolean,
     * null). UTF-8 strings are copied; byte strings and nested values fall
     * back to their string form.
     */
    public static Object plain(Object avroValue) {
        if (avroValue == null) {
            return null;
        }
        if (avroValue instanceof org.apache.avro.util.Utf8) {
            return avroValue.toString();
        }
        if (avroValue instanceof CharSequence || avroValue instanceof Number
                || avroValue instanceof Boolean) {
            return avroValue;
        }
        if (avroValue instanceof ByteBuffer) {
            return StandardCharsets.UTF_8.decode(((ByteBuffer) avroValue).duplicate()).toString();
        }
        return avroValue.toString();
    }

    public static double num(GenericRecord record, String field) {
        return ((Number) record.get(field)).doubleValue();
    }

    public static long lng(GenericRecord record, String field) {
        return ((Number) record.get(field)).longValue();
    }

    public static String str(GenericRecord record, String field) {
        Schema.Field f = record.getSchema().getField(field);
        Object v = f == null ? null : plain(record.get(field));
        return v == null ? null : v.toString();
    }

    /** Double value or null when the field is absent/null. */
    public static Double optNum(GenericRecord record, String field) {
        Schema.Field f = record.getSchema().getField(field);
        if (f == null) {
            return null;
        }
        Object v = record.get(field);
        return v == null ? null : ((Number) v).doubleValue();
    }

    public static Long optLng(GenericRecord record, String field) {
        Schema.Field f = record.getSchema().getField(field);
        if (f == null) {
            return null;
        }
        Object v = record.get(field);
        return v == null ? null : ((Number) v).longValue();
    }

    /** Render an Avro record as a JSON string (plain Java values only). */
    public static String recordToJson(GenericRecord record, ObjectMapper mapper) {
        Map<String, Object> tree = new TreeMap<>();
        for (Schema.Field field : record.getSchema().getFields()) {
            tree.put(field.name(), plain(record.get(field.name())));
        }
        try {
            return mapper.writeValueAsString(tree);
        } catch (IOException e) {
            return tree.toString();
        }
    }

    /** Raw bytes as a (possibly truncated) UTF-8 string, for DLQ payloads. */
    public static String payloadString(byte[] payload) {
        String s = new String(payload, StandardCharsets.UTF_8);
        return s.length() > 8192 ? s.substring(0, 8192) + "...(truncated)" : s;
    }

    // ------------------------------------------------------------------
    // Flink deserializers for registry-framed topics
    // ------------------------------------------------------------------

    /** Pass-through raw-bytes deserializer for KafkaSource. */
    public static final class BytesDeserializer implements DeserializationSchema<byte[]> {
        private static final long serialVersionUID = 1L;

        @Override
        public byte[] deserialize(byte[] message) {
            return message;
        }

        @Override
        public boolean isEndOfStream(byte[] nextElement) {
            return false;
        }

        @Override
        public TypeInformation<byte[]> getProducedType() {
            return TypeInformation.of(byte[].class);
        }
    }

    public static final class FramedDeserializer implements DeserializationSchema<GenericRecord> {
        private static final long serialVersionUID = 1L;
        private final RegistryClient registry;

        public FramedDeserializer(RegistryClient registry) {
            this.registry = registry;
        }

        @Override
        public GenericRecord deserialize(byte[] message) throws IOException {
            try {
                return AvroSerde.decode(message, registry);
            } catch (Exception e) {
                throw new IOException("confluent-framed avro decode failed: " + e.getMessage(), e);
            }
        }

        @Override
        public boolean isEndOfStream(GenericRecord nextElement) {
            return false;
        }

        @Override
        public TypeInformation<GenericRecord> getProducedType() {
            return TypeInformation.of(GenericRecord.class);
        }
    }

    /** Result of stripping the Confluent frame. */
    public static final class FramedPayload {
        public final int schemaId;
        public final byte[] body;

        FramedPayload(int schemaId, byte[] body) {
            this.schemaId = schemaId;
            this.body = body;
        }
    }

    /** Malformed frame / unresolvable schema id. */
    public static final class AvroFrameException extends IOException {
        public AvroFrameException(String message) {
            super(message);
        }
    }
}
