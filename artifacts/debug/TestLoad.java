public class TestLoad {
    public static void main(String[] args) throws Exception {
        Class<?> c = Class.forName("org.apache.kafka.clients.consumer.OffsetResetStrategy");
        System.out.println("ORS loaded from: " + c.getProtectionDomain().getCodeSource().getLocation());
        Object v = org.apache.kafka.clients.consumer.OffsetResetStrategy.EARLIEST;
        System.out.println("EARLIEST enum ok: " + v);
        Class<?> o = Class.forName("org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer");
        System.out.println("OffsetsInitializer loaded: " + o);
        o.getMethod("earliest").invoke(null);
        System.out.println("OffsetsInitializer.earliest() OK");
    }
}
