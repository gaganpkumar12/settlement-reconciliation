package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.io.IOException;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

final class OutboxPublisher {
    record Event(UUID id, String cellId, String kind, String aggregateId, long version, JsonNode payload) {
        String key() { return cellId+":"+aggregateId; }
    }
    record Claim(Event event, String owner, long generation) {}
    record Ack(String receipt, String topic, Integer partition, Long offset) {}
    interface Transport extends AutoCloseable {
        Future<Ack> send(Event event);
        @Override default void close() {}
    }
    interface AfterAck { void reached(Claim claim, Ack ack) throws Exception; }

    private final Db db;
    private final String worker;
    private final String destination;
    private final Duration lease;
    private final Transport transport;
    private final AfterAck afterAck;

    OutboxPublisher(Db db, String worker, String destination, Duration lease, Transport transport, AfterAck afterAck) {
        if (lease.compareTo(Duration.ofSeconds(1)) < 0) throw new IllegalArgumentException("Lease is too short");
        this.db = db;
        this.worker = worker;
        this.destination = destination;
        this.lease = lease;
        this.transport = transport;
        this.afterAck = afterAck;
    }

    List<Claim> claim(int limit) {
        if (limit < 1 || limit > 1000) throw new IllegalArgumentException("Publisher batch must be 1–1000");
        return db.tx(() -> db.sql.query("""
            WITH due AS (
                SELECT id FROM outbox WHERE cell_id=? AND destination=? AND published_at IS NULL AND due_at<=clock_timestamp()
                ORDER BY due_at,id LIMIT ? FOR UPDATE SKIP LOCKED
            )
            UPDATE outbox o SET lease_owner=?,lease_until=clock_timestamp()+(? * interval '1 millisecond'),
                due_at=clock_timestamp()+(? * interval '1 millisecond'), generation=o.generation+1
            FROM due WHERE o.id=due.id
            RETURNING o.id,o.cell_id,o.kind,o.aggregate_id,o.version,o.payload::text,o.generation
            """,(rs,index) -> new Claim(new Event(rs.getObject(1,UUID.class),rs.getString(2),rs.getString(3),
                rs.getString(4),rs.getLong(5),Json.read(rs.getString(6))),worker,rs.getLong(7)),
            db.cell,destination,limit,worker,lease.toMillis(),lease.toMillis()));
    }

    boolean acknowledge(Claim claim, Ack ack) {
        return db.sql.update("""
            UPDATE outbox SET published_at=clock_timestamp(),broker_receipt=?,lease_owner=NULL,lease_until=NULL,last_error=NULL
            WHERE id=? AND cell_id=? AND lease_owner=? AND generation=? AND lease_until>clock_timestamp() AND published_at IS NULL
            """,ack.receipt(),claim.event().id(),db.cell,claim.owner(),claim.generation()) == 1;
    }

    private void retry(Claim claim, Exception failure) {
        long ceiling = Math.min(30_000,500L << Math.min(10,claim.generation() - 1));
        long delay = ThreadLocalRandom.current().nextLong(ceiling / 2,ceiling + 1);
        db.sql.update("""
            UPDATE outbox SET lease_owner=NULL,lease_until=NULL,last_error=?,due_at=clock_timestamp()+(? * interval '1 millisecond')
            WHERE id=? AND cell_id=? AND lease_owner=? AND generation=? AND published_at IS NULL
            """,failure.getClass().getSimpleName(),delay,claim.event().id(),db.cell,claim.owner(),claim.generation());
    }

    int pump(int limit) throws Exception {
        List<Claim> claims = claim(limit);
        Map<Claim,Future<Ack>> inFlight = new LinkedHashMap<>();
        for (Claim claim : claims) {
            try { inFlight.put(claim,transport.send(claim.event())); }
            catch (RuntimeException e) { retry(claim,e); }
        }
        Map<Claim,Ack> confirmed = new LinkedHashMap<>();
        for (var entry : inFlight.entrySet()) {
            Ack ack;
            try { ack = entry.getValue().get(20,TimeUnit.SECONDS); }
            catch (ExecutionException | TimeoutException e) { retry(entry.getKey(),e); continue; }
            afterAck.reached(entry.getKey(),ack);
            confirmed.put(entry.getKey(),ack);
        }
        if (!confirmed.isEmpty()) {
            var receipts = confirmed.entrySet().stream().map(entry -> Map.of(
                "event_id",entry.getKey().event().id(),"owner",entry.getKey().owner(),
                "generation",entry.getKey().generation(),"receipt",entry.getValue().receipt())).toList();
            db.sql.update("""
                UPDATE outbox o SET published_at=clock_timestamp(),broker_receipt=a.receipt,
                    lease_owner=NULL,lease_until=NULL,last_error=NULL
                FROM jsonb_to_recordset(?::jsonb) AS a(event_id uuid,owner text,generation bigint,receipt text)
                WHERE o.id=a.event_id AND o.cell_id=? AND o.lease_owner=a.owner AND o.generation=a.generation
                    AND o.lease_until>clock_timestamp() AND o.published_at IS NULL
                """,Json.write(receipts),db.cell);
        }
        return claims.size();
    }

    static Properties kafkaProperties(String bootstrap, String security, String mechanism, String jaas) {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers",bootstrap);
        properties.setProperty("security.protocol",security);
        if (!mechanism.isBlank()) properties.setProperty("sasl.mechanism",mechanism);
        if (!jaas.isBlank()) properties.setProperty("sasl.jaas.config",jaas);
        return properties;
    }

    static final class Kafka implements Transport {
        private final KafkaProducer<String,String> producer;
        private final String topic;

        Kafka(Properties connection, String topic) {
            Properties props = new Properties();
            props.putAll(connection);
            props.put(ProducerConfig.ACKS_CONFIG,"all");
            props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,true);
            props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,15_000);
            props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,8_000);
            props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG,10_000);
            props.put(ProducerConfig.LINGER_MS_CONFIG,5);
            props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG,"lz4");
            producer = new KafkaProducer<>(props,new StringSerializer(),new StringSerializer());
            this.topic = topic;
        }

        @Override public Future<Ack> send(Event event) {
            CompletableFuture<Ack> future = new CompletableFuture<>();
            var record = new ProducerRecord<>(topic,event.key(),Json.write(event));
            record.headers().add("event_id",event.id().toString().getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            producer.send(record,(meta,error) -> {
                if (error != null) future.completeExceptionally(error);
                else future.complete(new Ack(meta.topic()+":"+meta.partition()+":"+meta.offset(),meta.topic(),meta.partition(),meta.offset()));
            });
            return future;
        }
        @Override public void close() { producer.close(Duration.ofSeconds(5)); }
    }

    static final class Sqs implements Transport {
        private final SqsClient client;
        private final String queue;
        Sqs(SqsClient client, String queue) { this.client = client; this.queue = queue; }
        @Override public Future<Ack> send(Event event) {
            String id = client.sendMessage(r -> r.queueUrl(queue).messageBody(Json.write(event))).messageId();
            return CompletableFuture.completedFuture(new Ack(id,null,null,null));
        }
        @Override public void close() { client.close(); }
    }

    static final class LocalNotifications implements Transport {
        private final Db db;
        LocalNotifications(Db db) { this.db = db; }
        @Override public Future<Ack> send(Event event) {
            db.sql.update("INSERT INTO local_notification(event_id,payload) VALUES(?,?::jsonb) ON CONFLICT DO NOTHING",
                event.id(),Json.write(event));
            return CompletableFuture.completedFuture(new Ack(event.id().toString(),null,null,null));
        }
    }

    static AfterAck isolatedCrashBarrier(Path directory, UUID selected) {
        return (claim,ack) -> {
            if (!claim.event().id().equals(selected)) return;
            Files.createDirectories(directory);
            Path barrier = directory.resolve("broker-ack.json");
            try {
                Files.writeString(barrier,Json.write(Map.of("event_id",selected,"task_pid",ProcessHandle.current().pid(),
                    "topic",ack.topic(),"partition",ack.partition(),"offset",ack.offset(),"generation",claim.generation())),
                    StandardOpenOption.CREATE_NEW);
            } catch (FileAlreadyExistsException ignored) { return; }
            while (!Files.exists(directory.resolve("release"))) Thread.sleep(25);
        };
    }
}
