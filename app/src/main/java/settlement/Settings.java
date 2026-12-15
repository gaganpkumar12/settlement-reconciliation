package settlement;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.io.IOException;
import java.nio.file.Path;
import java.time.*;
import java.util.*;

final class Settings {
    private Settings() {}
    static String get(String name, String fallback) {
        String found = System.getenv("SETTLEMENT_"+name);
        return found == null || found.isBlank() ? fallback : found;
    }
    static String cell() { return get("CELL","demo"); }
    static String reportNamespace() { return get("REPORT_NAMESPACE","main"); }
    static String topic() { return get("KAFKA_TOPIC","settlement-"+cell()); }
    static int chunk() { return Integer.parseInt(get("IMPORT_CHUNK","100")); }
    static int publisherBatch() { return Integer.parseInt(get("PUBLISHER_BATCH","128")); }
    static int reportBatch() { return Integer.parseInt(get("REPORT_BATCH","300")); }
    static Duration lease() { return Duration.ofSeconds(Long.parseLong(get("PUBLISHER_LEASE_SECONDS","45"))); }
    static Properties kafka() {
        String mechanism = get("KAFKA_SASL_MECHANISM","");
        Properties properties = OutboxPublisher.kafkaProperties(get("KAFKA_BOOTSTRAP","127.0.0.1:9092"),
            get("KAFKA_SECURITY","PLAINTEXT"),mechanism,get("KAFKA_JAAS",""));
        if ("AWS_MSK_IAM".equals(mechanism)) {
            properties.setProperty("sasl.jaas.config","software.amazon.msk.auth.iam.IAMLoginModule required;");
            properties.setProperty("sasl.client.callback.handler.class","software.amazon.msk.auth.iam.IAMClientCallbackHandler");
        }
        return properties;
    }
    static EvidenceStore evidence() {
        String bucket = get("S3_BUCKET","");
        if (bucket.isBlank()) return new EvidenceStore.Local(Path.of(get("EVIDENCE_DIR",".local/evidence")));
        var builder = S3Client.builder();
        String endpoint = get("S3_ENDPOINT","");
        var signing = software.amazon.awssdk.services.s3.presigner.S3Presigner.builder();
        if (!endpoint.isBlank()) {
            var uri = java.net.URI.create(endpoint);
            builder.endpointOverride(uri).forcePathStyle(true);
            signing.endpointOverride(uri).serviceConfiguration(software.amazon.awssdk.services.s3.S3Configuration.builder()
                .pathStyleAccessEnabled(true).checksumValidationEnabled(false).build());
        }
        return new EvidenceStore.S3(builder.build(),signing.build(),bucket);
    }
    static SqsClient sqs() {
        var builder = SqsClient.builder();
        String endpoint = get("SQS_ENDPOINT","");
        if (!endpoint.isBlank()) builder.endpointOverride(java.net.URI.create(endpoint));
        return builder.build();
    }
    static Ownership ownership() throws IOException {
        String path = get("OWNERSHIP_FILE","");
        return Ownership.read(path.isBlank() ? null : Path.of(path));
    }
    static OutboxPublisher.AfterAck afterAck() {
        String directory = get("TEST_FAULT_DIRECTORY","");
        String event = get("TEST_FAULT_EVENT","");
        if (directory.isBlank() && event.isBlank()) return (claim,ack) -> {};
        if (!"true".equals(get("ISOLATED_FAULT_TEST","")) || directory.isBlank() || event.isBlank())
            throw new IllegalStateException("After-ack failpoint requires an isolated test setting, event and directory");
        return OutboxPublisher.isolatedCrashBarrier(Path.of(directory),UUID.fromString(event));
    }

    static HikariDataSource dataSource() {
        var config = new HikariConfig();
        config.setJdbcUrl(get("DATABASE_URL","jdbc:postgresql://127.0.0.1:5432/settlement"));
        config.setUsername(get("DATABASE_USER","settlement"));
        config.setPassword(get("DATABASE_PASSWORD",""));
        config.setMaximumPoolSize(Integer.parseInt(get("DB_POOL","12")));
        config.setConnectionTimeout(5000);
        return new HikariDataSource(config);
    }
    static ImportService imports(Db db, EvidenceStore evidence, Ownership routes) {
        var reviews = new ReviewStore(db);
        var match = new MatchService(db,new PostingService(db),reviews,new Explanations(db,reviews));
        return new ImportService(db,evidence,match,reviews,routes,chunk());
    }
}
