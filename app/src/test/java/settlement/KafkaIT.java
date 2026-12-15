package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class KafkaIT extends DbRig {
    static EmbeddedKafkaKraftBroker broker;
    static Properties connection;

    @BeforeAll static void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1,1,"fault","report");
        broker.brokerProperties(Map.of("auto.create.topics.enable","false","group.initial.rebalance.delay.ms","0"));
        broker.afterPropertiesSet();
        connection = OutboxPublisher.kafkaProperties(broker.getBrokersAsString(),"PLAINTEXT","","");
    }

    @AfterAll static void closeBroker() { if (broker != null) broker.destroy(); }

    @Test void republishAfterBrokerAck_keepsOneEconomicEffect() throws Exception {
        imports.payment(payment("CAPTURE","p",100));
        UUID event = db.sql.queryForObject("SELECT id FROM outbox WHERE kind='JOURNAL'",UUID.class);
        Path barrierDir = raw.resolve("failpoint");
        Path processLog = raw.resolve("publisher.log");
        ProcessBuilder child = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
            "-cp",System.getProperty("surefire.test.class.path",System.getProperty("java.class.path")),
            "settlement.Application","ops","publisher");
        var config = child.environment();
        var jdbc = (org.springframework.jdbc.datasource.DriverManagerDataSource)dataSource;
        config.put("SETTLEMENT_DATABASE_URL",jdbc.getUrl());
        config.put("SETTLEMENT_DATABASE_USER",jdbc.getUsername());
        config.put("SETTLEMENT_DATABASE_PASSWORD",jdbc.getPassword());
        config.put("SETTLEMENT_KAFKA_BOOTSTRAP",broker.getBrokersAsString());
        config.put("SETTLEMENT_KAFKA_TOPIC","fault");
        config.put("SETTLEMENT_PUBLISHER_BATCH","1");
        config.put("SETTLEMENT_PUBLISHER_LEASE_SECONDS","10");
        config.put("SETTLEMENT_ISOLATED_FAULT_TEST","true");
        config.put("SETTLEMENT_TEST_FAULT_DIRECTORY",barrierDir.toString());
        config.put("SETTLEMENT_TEST_FAULT_EVENT",event.toString());
        Process killed = child.redirectErrorStream(true).redirectOutput(processLog.toFile()).start();
        JsonNode ack;
        try {
            await(Duration.ofSeconds(30),() -> Files.exists(barrierDir.resolve("broker-ack.json")) &&
                Files.size(barrierDir.resolve("broker-ack.json"))>0);
            ack = Json.read(Files.readString(barrierDir.resolve("broker-ack.json")));
            int partition = ack.path("partition").asInt();
            long offset = ack.path("offset").asLong();
            independentlyRead("fault",partition,offset,event);
            assertEquals(0,db.count("SELECT count(*) FROM outbox WHERE id=? AND published_at IS NOT NULL",event));
            assertEquals(1,Db.number(db.one("SELECT generation FROM outbox WHERE id=?",event),"generation"));
            killed.destroyForcibly();
            assertTrue(killed.waitFor(10,TimeUnit.SECONDS));
            assertNotEquals(0,killed.exitValue());
        } finally {
            if (killed.isAlive()) killed.destroyForcibly();
        }

        long started = System.nanoTime();
        try (var transport = new OutboxPublisher.Kafka(connection,"fault");
             var consumer = new ReportingConsumer(db,"fault-proof","fault",connection,10)) {
            var replacement = new OutboxPublisher(db,"successor","KAFKA",Duration.ofSeconds(12),transport,(claim,retryAck)->{});
            await(Duration.ofSeconds(20),() -> replacement.pump(1)==1);
            var persisted = db.one("SELECT generation,broker_receipt FROM outbox WHERE id=? AND published_at IS NOT NULL",event);
            assertEquals(2,Db.number(persisted,"generation"));
            var second = Db.text(persisted,"broker_receipt").split(":");
            long secondOffset = Long.parseLong(second[2]);
            assertTrue(secondOffset > ack.path("offset").asLong());
            independentlyRead("fault",Integer.parseInt(second[1]),secondOffset,event);
            await(Duration.ofSeconds(15),() -> {
                consumer.poll(Duration.ofMillis(500),true);
                return db.count("SELECT coalesce(max(next_offset),0) FROM reporting_watermark WHERE namespace='fault-proof'") > secondOffset;
            });
            assertEquals(1,db.count("SELECT count(*) FROM reporting_inbox WHERE namespace='fault-proof' AND event_id=?",event));
            assertEquals(1,db.count("SELECT count(*) FROM journal WHERE economic_effect_key='capture:sim-payment:p:recognized'"));
            Map<String,Object> proof = new LinkedHashMap<>();
            proof.put("event_id",event);
            proof.put("task_pid",killed.pid());
            proof.put("exit_code",killed.exitValue());
            proof.put("topic","fault");
            proof.put("first_offset",ack.path("offset").asLong());
            proof.put("replay_offset",secondOffset);
            proof.put("first_generation",1);
            proof.put("replay_generation",2);
            proof.put("published_before_kill",false);
            proof.put("journals",1);
            proof.put("inbox_entries",1);
            proof.put("recovery_seconds",(System.nanoTime()-started)/1e9);
            System.out.println("FAULT_PROOF "+Json.write(proof));
        }
    }

    @Test void deathBeforeSendAndUnknownBrokerOutcomePreserveIdentity() throws Exception {
        imports.payment(payment("CAPTURE","p",100));
        try (var transport = new OutboxPublisher.Kafka(connection,"fault")) {
            var first = new OutboxPublisher(db,"dead","KAFKA",Duration.ofSeconds(3),transport,(claim,ack)->{});
            var abandoned = first.claim(1).getFirst();
            db.sql.update("UPDATE outbox SET due_at=clock_timestamp()-interval '1 second',lease_until=clock_timestamp()-interval '1 second'");
            OutboxPublisher.Transport unknown = event -> {
                try { transport.send(event).get(10,TimeUnit.SECONDS); }
                catch (Exception e) { throw new IllegalStateException(e); }
                return java.util.concurrent.CompletableFuture.failedFuture(new java.util.concurrent.TimeoutException("append outcome unknown"));
            };
            var second = new OutboxPublisher(db,"unknown","KAFKA",Duration.ofSeconds(10),unknown,(claim,ack)->{});
            assertEquals(1,second.pump(1));
            assertFalse(first.acknowledge(abandoned,new OutboxPublisher.Ack("late",null,null,null)));
            db.sql.update("UPDATE outbox SET due_at=clock_timestamp()-interval '1 second'");
            var finalAttempt = new OutboxPublisher(db,"healthy","KAFKA",Duration.ofSeconds(10),transport,(claim,ack)->{});
            assertEquals(1,finalAttempt.pump(1));
            assertEquals(3,db.count("SELECT generation FROM outbox WHERE id=? AND published_at IS NOT NULL",abandoned.event().id()));
            assertEquals(1,db.count("SELECT count(*) FROM journal"));
        }
    }

    @Test void replayAfterProjectionCommitKeepsNewestSnapshotAndArchivesPoison() throws Exception {
        fixture("PAYMENT");
        fixture("PROCESSOR");
        fixture("BANK");
        process("late","BANK",bank("B-3","L-2",100));
        JsonNode newest = snapshot("B-2");
        JsonNode original = Json.read(db.string("""
            SELECT snapshot::text FROM deposit_explanation WHERE deposit_id='B-2' ORDER BY version LIMIT 1
            """));
        UUID event = UUID.randomUUID();
        var current = new OutboxPublisher.Event(event,"demo","EXPLANATION","B-2",newest.path("version").asLong(),newest);
        try (var transport = new OutboxPublisher.Kafka(connection,"report")) {
            var first = transport.send(current).get(10,TimeUnit.SECONDS);
            try (var interrupted = new ReportingConsumer(db,"crash-consumer","report",connection,25)) {
                await(Duration.ofSeconds(15),() -> interrupted.poll(Duration.ofMillis(300),false)>0);
            }
            assertEquals(1,db.count("SELECT count(*) FROM reporting_view WHERE namespace='crash-consumer'"));
            transport.send(current).get(10,TimeUnit.SECONDS);
            transport.send(new OutboxPublisher.Event(UUID.randomUUID(),"demo","EXPLANATION","B-2",
                original.path("version").asLong(),original)).get(10,TimeUnit.SECONDS);
            UUID poison = UUID.randomUUID();
            transport.send(new OutboxPublisher.Event(poison,"demo","UNSUPPORTED","B-2",1,original)).get(10,TimeUnit.SECONDS);
            try (var resumed = new ReportingConsumer(db,"crash-consumer","report",connection,25)) {
                await(Duration.ofSeconds(20),() -> {
                    resumed.poll(Duration.ofMillis(350),true);
                    return db.count("SELECT count(*) FROM reporting_poison WHERE original_delivery_id=?",poison.toString())==1;
                });
            }
            assertEquals(1,db.count("SELECT count(*) FROM reporting_inbox WHERE namespace='crash-consumer' AND event_id=?",event));
            assertEquals(newest.path("version").asLong(),db.count("SELECT version FROM reporting_view WHERE namespace='crash-consumer'"));
            assertEquals(first.offset().longValue(),db.count("SELECT offset_id FROM reporting_inbox WHERE event_id=?",event));
            assertTrue(db.string("SELECT input_pointer FROM reporting_poison WHERE original_delivery_id=?",poison.toString()).startsWith("kafka://report/"));
            var publisher = new OutboxPublisher(db,"rebuild-publisher","KAFKA",Duration.ofSeconds(20),transport,(claim,ack)->{});
            while (publisher.pump(100)>0) {}
            try (var rebuilt = new ReportingConsumer(db,"clean-rebuild","report",connection,100)) {
                await(Duration.ofSeconds(20),() -> {
                    rebuilt.poll(Duration.ofMillis(350),true);
                    return rebuilt.frontier().isEmpty() && ReportingConsumer.mismatches(db,"clean-rebuild")==0;
                });
            }
            ReportingConsumer.seedAuthoritative(db,"checkpoint");
            assertEquals(Recovery.projectionHash(db,"checkpoint"),Recovery.projectionHash(db,"clean-rebuild"));
        }
    }

    static void independentlyRead(String topic,int partition,long offset,UUID event) {
        Properties settings = new Properties();
        settings.putAll(connection);
        settings.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,false);
        try (var observer = new KafkaConsumer<>(settings,new StringDeserializer(),new StringDeserializer())) {
            var tp = new TopicPartition(topic,partition);
            observer.assign(List.of(tp));
            observer.seek(tp,offset);
            await(Duration.ofSeconds(10),() -> observer.poll(Duration.ofMillis(300)).records(tp).stream()
                .anyMatch(row -> row.offset()==offset && Json.read(row.value()).path("id").asText().equals(event.toString())));
        } catch (Exception e) { throw new IllegalStateException("Independent observer could not confirm broker append",e); }
    }

    static void await(Duration timeout, java.util.concurrent.Callable<Boolean> done) throws Exception {
        long deadline = System.nanoTime()+timeout.toNanos();
        while (System.nanoTime()<deadline) {
            if (done.call()) return;
            Thread.sleep(25);
        }
        fail("Condition timed out after "+timeout);
    }
}
