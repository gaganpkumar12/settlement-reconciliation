package settlement;

import org.flywaydb.core.Flyway;

import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

final class Operations {
    private Operations() {}

    static void run(String[] args) throws Exception {
        if (args.length == 0) throw new IllegalArgumentException("Choose migrate, init-cell, seed, replay, resume-import, orphans, publisher, drain, verify-projection, fence or unfence");
        try (var source = Settings.dataSource()) {
            Db db = new Db(source,Settings.cell(),Clock.systemUTC());
            switch (args[0]) {
                case "migrate" -> Flyway.configure().dataSource(source).load().migrate();
                case "init-cell" -> initCell(db);
                case "provision" -> {
                    Flyway.configure().dataSource(source).load().migrate();
                    initCell(db);
                    Provision.roles(db);
                    Provision.topic(Integer.parseInt(Settings.get("KAFKA_PARTITIONS","6")),
                        Short.parseShort(Settings.get("KAFKA_REPLICATION","3")),Short.parseShort(Settings.get("KAFKA_MIN_ISR","2")));
                }
                case "topic" -> Provision.topic(Integer.parseInt(args[1]),Short.parseShort(args[2]),Short.parseShort(args[3]));
                case "seed" -> archive(db,Path.of(args.length > 1 ? args[1] : "fixtures/tiny"),"tiny",false);
                case "replay" -> archive(db,Path.of(args[1]),args[2],true);
                case "replay-lanes" -> parallelArchive(db,Path.of(args[1]),args[2]);
                case "redrive-poison" -> redrivePoison(db,args[1],args[2],Integer.parseInt(args[3]),Long.parseLong(args[4]));
                case "inspect-event" -> inspectEvent(args[1],Integer.parseInt(args[2]),Long.parseLong(args[3]),UUID.fromString(args[4]));
                case "orphans" -> {
                    try (var evidence = Settings.evidence()) {
                        System.out.println(Json.write(Settings.imports(db,evidence,Settings.ownership()).orphans()));
                    }
                }
                case "resume-import" -> {
                    if (args.length != 2) throw new IllegalArgumentException("Usage: ops resume-import MANIFEST_ID");
                    UUID id = UUID.fromString(args[1]);
                    try (var store = Settings.evidence()) {
                        long cursor = Settings.imports(db,store,Settings.ownership()).resume(id);
                        System.out.println(Json.write(Map.of("id",id,"status","RUNNING","cursor_row",cursor)));
                    }
                }
                case "redrive-parked" -> {
                    try (var store = Settings.evidence()) {
                        System.out.println(Json.write(Settings.imports(db,store,Settings.ownership())
                            .redriveParked(args[1],Long.parseLong(args[2]))));
                    }
                }
                case "publisher" -> publisher(db);
                case "drain" -> drain(db,args.length > 1 ? args[1] : Settings.reportNamespace(),false);
                case "verify-projection" -> drain(db,args.length > 1 ? args[1] : "rebuild-"+UUID.randomUUID(),true);
                case "fence" -> setFence(db,false,args[1]);
                case "unfence" -> setFence(db,true,args[1]);
                case "export-recovery" -> Recovery.export(db,Path.of(args[1]));
                case "recover" -> {
                    try (var evidence = Settings.evidence()) {
                        Recovery.replay(db,Settings.imports(db,evidence,Settings.ownership()),Path.of(args[1]));
                    }
                }
                default -> throw new IllegalArgumentException("Unknown operation "+args[0]);
            }
        }
    }

    private static void initCell(Db db) {
        db.tx(() -> {
            db.sql.update("INSERT INTO cell_state(cell_id) VALUES(?) ON CONFLICT DO NOTHING",db.cell);
            db.sql.update("""
                INSERT INTO account(cell_id,code,currency) SELECT ?,code,currency FROM account WHERE cell_id='demo'
                ON CONFLICT DO NOTHING
                """,db.cell);
            return null;
        });
    }

    private static void archive(Db db, Path path, String run, boolean replay) throws Exception {
        Source.requireId(run);
        try (var evidence = Settings.evidence()) {
            ImportService imports = Settings.imports(db,evidence,Settings.ownership());
            List<Path> files;
            if (replay) {
                try (var listed = Files.list(path)) {
                    files = listed.filter(file -> file.toString().endsWith(".jsonl") || file.toString().endsWith(".jsonl.gz"))
                        .sorted().toList();
                }
            } else {
                files = List.of(path.resolve("payment.jsonl"),path.resolve("processor.jsonl"),path.resolve("bank.jsonl"));
            }
            if (files.isEmpty()) throw new IllegalArgumentException("No input files in "+path);
            long start = System.nanoTime();
            long offered = 0;
            for (Path file : files) {
                if (Files.size(file) > EvidenceStore.MAX_BYTES) throw new IllegalArgumentException("Input exceeds batch limit");
                byte[] raw = Files.readAllBytes(file);
                var submission = replay ? imports.submitSimulator(run+":"+file.getFileName(),raw) :
                    imports.submit(run+":"+file.getFileName(),file.getFileName().toString().split("\\.")[0].toUpperCase(Locale.ROOT),raw);
                imports.process(submission.id(),0);
                var row = imports.manifest(submission.id());
                if (!"COMPLETE".equals(row.get("status"))) throw new IllegalStateException("Input did not complete: "+file);
                offered += Db.number(row,"cursor_row");
                System.out.println(Json.write(Map.of("file",file.getFileName().toString(),"rows",row.get("cursor_row"),
                    "new",row.get("accepted_rows"),"duplicates",row.get("duplicate_rows"),"parked",row.get("parked_rows"),
                    "invalid",row.get("invalid_rows"),"conflicts",row.get("conflict_rows"))));
            }
            double seconds = (System.nanoTime()-start)/1e9;
            System.out.println(Json.write(Map.of("offered",offered,"seconds",seconds,"offered_rows_per_second",offered/seconds,
                "cell",db.cell,"run",run)));
        }
    }

    private static void parallelArchive(Db db, Path path, String run) throws Exception {
        List<Path> lanes;
        try (var files = Files.list(path)) {
            lanes = files.filter(Files::isDirectory).sorted().toList();
        }
        if (lanes.isEmpty() || lanes.size() > 32) throw new IllegalArgumentException("Expected 1–32 cohort-stable lanes");
        long start = System.nanoTime();
        try (var workers = Executors.newFixedThreadPool(lanes.size())) {
            var futures = lanes.stream().map(lane -> workers.submit(() -> {
                archive(db,lane,run+"-"+lane.getFileName(),true);
                return null;
            })).toList();
            for (var future : futures) future.get();
        }
        System.out.println(Json.write(Map.of("run",run,"lanes",lanes.size(),"elapsed_seconds",(System.nanoTime()-start)/1e9)));
    }

    static void redrivePoison(Db db, String namespace, String topic, int partition, long offset) throws Exception {
        var row = db.one("""
            SELECT original_delivery_id,redrive_receipt FROM reporting_poison
            WHERE namespace=? AND topic=? AND partition_id=? AND offset_id=?
            """,namespace,topic,partition,offset);
        if (row == null) throw new IllegalArgumentException("No poison record at this delivery position");
        if (row.get("redrive_receipt") != null) {
            System.out.println(Json.write(Map.of("redrive_receipt",row.get("redrive_receipt"),"replay",true)));
            return;
        }
        UUID id = UUID.fromString(Db.text(row,"original_delivery_id"));
        var original = db.one("""
            SELECT id,cell_id,kind,aggregate_id,version,payload::text FROM outbox
            WHERE cell_id=? AND id=? AND destination='KAFKA'
            """,db.cell,id);
        if (original == null) throw new IllegalStateException("No authoritative outbox event for the malformed delivery");
        var event = new OutboxPublisher.Event(id,db.cell,Db.text(original,"kind"),Db.text(original,"aggregate_id"),
            Db.number(original,"version"),Json.read(Db.text(original,"payload")));
        try (var transport = new OutboxPublisher.Kafka(Settings.kafka(),Settings.topic())) {
            var ack = transport.send(event).get(20,TimeUnit.SECONDS);
            db.sql.update("""
                UPDATE reporting_poison SET redriven_at=clock_timestamp(),redrive_receipt=?
                WHERE namespace=? AND topic=? AND partition_id=? AND offset_id=? AND redriven_at IS NULL
                """,ack.receipt(),namespace,topic,partition,offset);
            System.out.println(Json.write(Map.of("event_id",id,"redrive_receipt",ack.receipt())));
        }
    }

    private static void inspectEvent(String name,int partition,long offset,UUID id) {
        Properties config = Settings.kafka();
        config.put("enable.auto.commit",false);
        try (var consumer = new org.apache.kafka.clients.consumer.KafkaConsumer<>(config,
            new org.apache.kafka.common.serialization.StringDeserializer(),new org.apache.kafka.common.serialization.StringDeserializer())) {
            var target = new org.apache.kafka.common.TopicPartition(name,partition);
            consumer.assign(List.of(target));
            consumer.seek(target,offset);
            long deadline = System.nanoTime()+Duration.ofSeconds(20).toNanos();
            while (System.nanoTime()<deadline) {
                for (var row : consumer.poll(Duration.ofMillis(250)).records(target)) {
                    if (row.offset()==offset && Json.read(row.value()).path("id").asText().equals(id.toString())) {
                        System.out.println(Json.write(Map.of("event_id",id,"topic",name,"partition",partition,"offset",offset)));
                        return;
                    }
                }
            }
            throw new IllegalStateException("Event not independently visible at the claimed broker offset");
        }
    }

    static void publisher(Db db) throws Exception {
        try (var transport = new OutboxPublisher.Kafka(Settings.kafka(),Settings.topic())) {
            var publisher = new OutboxPublisher(db,UUID.randomUUID().toString(),"KAFKA",Settings.lease(),transport,Settings.afterAck());
            while (true) if (publisher.pump(Settings.publisherBatch()) == 0) Thread.sleep(40);
        }
    }

    private static void drain(Db db, String namespace, boolean rebuild) throws Exception {
        long start = System.nanoTime();
        if (rebuild) ReportingConsumer.seedAuthoritative(db,namespace);
        String worker = UUID.randomUUID().toString();
        try (var transport = new OutboxPublisher.Kafka(Settings.kafka(),Settings.topic());
             var consumer = new ReportingConsumer(db,namespace,Settings.topic(),Settings.kafka(),Settings.reportBatch());
             var executor = Executors.newSingleThreadExecutor()) {
            var publisher = new OutboxPublisher(db,worker,"KAFKA",Settings.lease(),transport,(claim,ack)->{});
            String queue = Settings.get("REVIEW_QUEUE","");
            try (OutboxPublisher.Transport notice = queue.isBlank() ?
                new OutboxPublisher.LocalNotifications(db) : new OutboxPublisher.Sqs(Settings.sqs(),queue)) {
                var review = new OutboxPublisher(db,worker,"REVIEW",Settings.lease(),notice,(claim,ack)->{});
                // The initial, committed membership is the recovery cut. New records can be published concurrently.
                Set<UUID> cut = consumer.frontier();
                try (var admin = org.apache.kafka.clients.admin.Admin.create(Settings.kafka())) {
                    var topic = admin.describeTopics(List.of(Settings.topic())).allTopicNames().get(15,TimeUnit.SECONDS).get(Settings.topic());
                    var request = new HashMap<org.apache.kafka.common.TopicPartition,org.apache.kafka.clients.admin.OffsetSpec>();
                    topic.partitions().forEach(p -> request.put(new org.apache.kafka.common.TopicPartition(Settings.topic(),p.partition()),
                        org.apache.kafka.clients.admin.OffsetSpec.latest()));
                    var end = admin.listOffsets(request).all().get(15,TimeUnit.SECONDS);
                    System.out.println(Json.write(Map.of("cut_events",cut.size(),"cut_sha256",Json.sha(
                        cut.stream().map(UUID::toString).sorted().collect(java.util.stream.Collectors.joining("\n"))),
                        "broker_frontier",end.entrySet().stream().collect(java.util.stream.Collectors.toMap(
                            e->e.getKey().toString(),e->e.getValue().offset())))));
                }
                var sending = executor.submit(() -> {
                    while (!Thread.currentThread().isInterrupted()) {
                        int count = publisher.pump(Settings.publisherBatch()) + review.pump(10);
                        if (count == 0) Thread.sleep(80);
                    }
                    return null;
                });
                try {
                    while (System.nanoTime()-start < Duration.ofMinutes(20).toNanos()) {
                        if (sending.isDone()) sending.get();
                        int received = consumer.poll(Duration.ofMillis(200),true);
                        if (received == 0 && consumer.frontier().isEmpty() &&
                            db.count("SELECT count(*) FROM outbox WHERE cell_id=? AND published_at IS NULL",db.cell)==0 &&
                            ReportingConsumer.mismatches(db,namespace)==0) {
                            System.out.println(Json.write(Map.of("namespace",namespace,"mismatches",0,"cut_events",cut.size(),
                                "seconds",(System.nanoTime()-start)/1e9,
                                "projection_sha256",Recovery.projectionHash(db,namespace))));
                            return;
                        }
                    }
                    throw new IllegalStateException("Projection catch-up exceeded the configured drill window");
                } finally {
                    sending.cancel(true);
                }
            }
        }
    }

    private static void setFence(Db db, boolean enabled, String expectedEpoch) {
        long epoch = Long.parseLong(expectedEpoch);
        if (db.sql.update("""
            UPDATE cell_state SET writes_enabled=?,epoch=epoch+1 WHERE cell_id=? AND epoch=? AND writes_enabled<>?
            """,enabled,db.cell,epoch,enabled)!=1)
            throw new IllegalStateException("Ownership epoch/state changed");
        System.out.println(Json.write(Map.of("cell",db.cell,"writes_enabled",enabled,"epoch",epoch+1)));
    }
}
