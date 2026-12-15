package settlement;

import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.*;
import org.springframework.scheduling.annotation.*;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.time.*;
import java.util.*;

@SpringBootApplication
@EnableScheduling
public class Application {
    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("tiny")) {
            TinyDemo.main(Arrays.copyOfRange(args,1,args.length));
            return;
        }
        if (args.length > 0 && args[0].equals("ops")) {
            Operations.run(Arrays.copyOfRange(args,1,args.length));
            return;
        }
        SpringApplication application = new SpringApplication(Application.class);
        if (Arrays.stream(args).anyMatch(arg -> arg.startsWith("--spring.profiles.active=") &&
            !Arrays.asList(arg.substring(arg.indexOf('=')+1).split(",")).contains("api")))
            application.setWebApplicationType(WebApplicationType.NONE);
        application.run(args);
    }

    @Bean Db db(DataSource source) { return new Db(source,Settings.cell(),Clock.systemUTC()); }
    @Bean PostingService posting(Db db) { return new PostingService(db); }
    @Bean ReviewStore reviews(Db db) { return new ReviewStore(db); }
    @Bean Explanations explanations(Db db, ReviewStore reviews) { return new Explanations(db,reviews); }
    @Bean MatchService match(Db db, PostingService posting, ReviewStore review, Explanations explanations) {
        return new MatchService(db,posting,review,explanations);
    }
    @Bean @Profile({"api","import"}) EvidenceStore evidence() { return Settings.evidence(); }
    @Bean @Profile({"api","import"}) ImportService imports(Db db, EvidenceStore evidence, MatchService match, ReviewStore reviews) throws java.io.IOException {
        return new ImportService(db,evidence,match,reviews,Settings.ownership(),Settings.chunk());
    }
    @Bean TaskSchedulerRouter servletIndependentTaskScheduler() {
        return new TaskSchedulerRouter();
    }

    static final class TaskSchedulerRouter extends org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler {
        TaskSchedulerRouter() { setPoolSize(5); setThreadNamePrefix("settlement-worker-"); }
    }

    @Bean @Profile("import") ImportLoop importLoop(ImportService imports, MatchService match) {
        return new ImportLoop(imports,match);
    }
    @Bean @Profile("publisher") PublishLoop publishLoop(Db db) { return new PublishLoop(db); }
    @Bean @Profile("report") ReportLoop reportLoop(Db db) { return new ReportLoop(db); }

    static final class ImportLoop implements AutoCloseable {
        private final ImportService imports;
        private final MatchService match;
        private final String queue = Settings.get("IMPORT_QUEUE","");
        private final software.amazon.awssdk.services.sqs.SqsClient sqs;
        ImportLoop(ImportService imports, MatchService match) {
            this.imports = imports;
            this.match = match;
            sqs = queue.isBlank() ? null : Settings.sqs();
        }
        @Scheduled(fixedDelayString = "${SETTLEMENT_IMPORT_WAIT_MS:250}")
        public void scan() throws java.io.IOException { imports.processNext(); }
        @Scheduled(fixedDelay = 1000)
        public void notices() throws java.io.IOException {
            if (sqs == null) return;
            var messages = sqs.receiveMessage(r -> r.queueUrl(queue).waitTimeSeconds(10).maxNumberOfMessages(5)).messages();
            for (var message : messages) {
                try {
                    UUID id = UUID.fromString(Json.read(message.body()).path("manifest_id").asText());
                    imports.process(id,0);
                    sqs.deleteMessage(r -> r.queueUrl(queue).receiptHandle(message.receiptHandle()));
                } catch (IllegalArgumentException | DomainError invalid) {
                    LoggerFactory.getLogger(ImportLoop.class).warn("Import notice {} was rejected. Queue redrive applies.",message.messageId());
                }
            }
        }
        @Scheduled(fixedDelay = 5000)
        public void age() { match.ageDependencies(100); }
        @Override public void close() { if (sqs != null) sqs.close(); }
    }

    static final class PublishLoop implements AutoCloseable {
        private final OutboxPublisher kafka;
        private final OutboxPublisher notifications;
        private final OutboxPublisher.Transport kafkaTransport;
        private final OutboxPublisher.Transport reviewTransport;
        private final Db db;
        private final String worker = UUID.randomUUID().toString();
        PublishLoop(Db db) {
            this.db = db;
            kafkaTransport = new OutboxPublisher.Kafka(Settings.kafka(),Settings.topic());
            String queue = Settings.get("REVIEW_QUEUE","");
            reviewTransport = queue.isBlank() ? new OutboxPublisher.LocalNotifications(db) : new OutboxPublisher.Sqs(Settings.sqs(),queue);
            kafka = new OutboxPublisher(db,worker,"KAFKA",Settings.lease(),kafkaTransport,Settings.afterAck());
            notifications = new OutboxPublisher(db,worker,"REVIEW",Settings.lease(),reviewTransport,(claim,ack) -> {});
        }
        @Scheduled(fixedDelayString = "${SETTLEMENT_PUBLISHER_WAIT_MS:100}")
        public void messages() throws Exception { kafka.pump(Settings.publisherBatch()); }
        @Scheduled(fixedDelay = 500)
        public void notifications() throws Exception { notifications.pump(10); }
        @Scheduled(fixedDelay = 15_000)
        public void metrics() {
            var fields = db.one("""
                SELECT
                    coalesce((SELECT extract(epoch from clock_timestamp()-min(created_at)) FROM outbox
                        WHERE cell_id=? AND published_at IS NULL),0)::float8 AS outbox_lag_seconds,
                    coalesce((SELECT extract(epoch from clock_timestamp()-min(created_at)) FROM import_manifest
                        WHERE cell_id=? AND status IN ('QUEUED','RUNNING')),0)::float8 AS import_lag_seconds,
                    coalesce((SELECT sum(observed-allocated) FROM bank_deposit WHERE cell_id=? AND NOT reversed),0)::numeric
                      + coalesce((SELECT sum(expected-allocated) FROM payout_leg WHERE cell_id=?),0)::numeric AS unmatched_gross_cents,
                    coalesce((SELECT extract(epoch from clock_timestamp()-min(created_at)) FROM review_case
                        WHERE cell_id=? AND state='OPEN'),0)::float8 AS review_age_seconds
                """,db.cell,db.cell,db.cell,db.cell,db.cell);
            metrics(db.cell,fields);
        }

        private static void metrics(String cell, Map<String,Object> fields) {
            List<Map<String,String>> names = fields.keySet().stream().map(key ->
                Map.of("Name",key,"Unit",key.endsWith("_seconds") ? "Seconds" : "Count")).toList();
            Map<String,Object> metric = new LinkedHashMap<>(fields);
            metric.put("Cell",cell);
            metric.put("_aws",Map.of("Timestamp",System.currentTimeMillis(),"CloudWatchMetrics",
                List.of(Map.of("Namespace","Settlement","Dimensions",List.of(List.of("Cell")),"Metrics",names))));
            System.out.println(Json.write(metric));
        }

        @Override public void close() { kafkaTransport.close(); reviewTransport.close(); }
    }

    static final class ReportLoop implements AutoCloseable {
        private final ReportingConsumer consumer;
        private final Db db;
        ReportLoop(Db db) {
            this.db = db;
            consumer = new ReportingConsumer(db,Settings.reportNamespace(),Settings.topic(),Settings.kafka(),Settings.reportBatch());
        }
        @Scheduled(fixedDelayString = "${SETTLEMENT_REPORT_WAIT_MS:25}")
        public synchronized void consume() { consumer.poll(Duration.ofMillis(200),true); }
        @Scheduled(fixedDelay = 15_000)
        public void freshness() {
            var fields = db.one("""
                SELECT coalesce((SELECT extract(epoch FROM clock_timestamp()-o.created_at) FROM outbox o
                    WHERE o.cell_id=? AND o.destination='KAFKA' AND NOT EXISTS (
                        SELECT 1 FROM reporting_inbox i WHERE i.namespace=? AND i.event_id=o.id)
                    ORDER BY o.created_at,o.id LIMIT 1),0)::float8 AS report_lag_seconds,
                    (SELECT count(*) FROM reporting_poison WHERE namespace=? AND redriven_at IS NULL) AS unresolved_poison
                """,db.cell,Settings.reportNamespace(),Settings.reportNamespace());
            PublishLoop.metrics(db.cell,fields);
        }
        @Override public synchronized void close() { consumer.close(); }
    }
}
