package ai.nigrani.logs;

import java.nio.file.Path;

/** Settings, read from environment variables (all optional; the defaults run everything on one laptop). */
public record Config(String kafka, String topic, int partitions, int port, Path clientsFile, Path outDir) {

    public static Config fromEnv() {
        return new Config(
                env("NIGRANI_KAFKA", "localhost:9092"),
                env("NIGRANI_TOPIC", "nigrani.logs"),
                Integer.parseInt(env("NIGRANI_TOPIC_PARTITIONS", "3")),
                Integer.parseInt(env("NIGRANI_PORT", "8095")),
                Path.of(env("NIGRANI_CLIENTS", "config/clients.json")),
                Path.of(env("NIGRANI_OUT", "data/out")));
    }

    private static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v.trim();
    }
}
