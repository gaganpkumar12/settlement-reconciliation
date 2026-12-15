package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;

final class ReportingConsumer implements AutoCloseable {
    private final Db db;
    private final String namespace;
    private final KafkaConsumer<String,String> consumer;

    ReportingConsumer(Db db, String namespace, String topic, Properties connection, int maxBatch) {
        this.db = db;
        this.namespace = Source.requireId(namespace);
        Properties props = new Properties();
        props.putAll(connection);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,"settlement-"+db.cell+"-"+namespace);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,maxBatch);
        consumer = new KafkaConsumer<>(props,new StringDeserializer(),new StringDeserializer());
        consumer.subscribe(List.of(topic));
    }

    int poll(Duration timeout, boolean commitOffset) {
        ConsumerRecords<String,String> records = consumer.poll(timeout);
        if (records.isEmpty()) return 0;
        Map<TopicPartition,OffsetAndMetadata> offsets = new HashMap<>();
        try {
            db.tx(() -> {
                List<Map<String,Object>> accepted = new ArrayList<>();
                for (var partition : records.partitions()) {
                    var ordered = records.records(partition);
                    for (var row : ordered) {
                        var value = readOrArchive(row,accepted.size());
                        if (value != null) accepted.add(value);
                    }
                    long next = ordered.getLast().offset()+1;
                    offsets.put(partition,new OffsetAndMetadata(next));
                    db.sql.update("""
                        INSERT INTO reporting_watermark(namespace,topic,partition_id,next_offset) VALUES(?,?,?,?)
                        ON CONFLICT(namespace,topic,partition_id) DO UPDATE SET
                            next_offset=greatest(reporting_watermark.next_offset,excluded.next_offset),
                            updated_at=clock_timestamp()
                        """,namespace,partition.topic(),partition.partition(),next);
                }
                apply(accepted);
                return null;
            });
        } catch (RuntimeException failure) {
            records.partitions().forEach(partition -> consumer.seek(partition,records.records(partition).getFirst().offset()));
            throw failure;
        }
        if (commitOffset) consumer.commitSync(offsets);
        return records.count();
    }

    private Map<String,Object> readOrArchive(ConsumerRecord<String,String> row, int ordinal) {
        OutboxPublisher.Event event;
        try {
            event = decode(row.value());
        } catch (RuntimeException failure) {
            var header = row.headers().lastHeader("event_id");
            String delivery = header == null ? row.topic()+":"+row.partition()+":"+row.offset() :
                new String(header.value(),java.nio.charset.StandardCharsets.UTF_8);
            db.sql.update("""
                INSERT INTO reporting_poison(namespace,topic,partition_id,offset_id,original_delivery_id,input_pointer,payload,reason)
                VALUES(?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING
                """,namespace,row.topic(),row.partition(),row.offset(),delivery.replace("\0",""),
                "kafka://"+row.topic()+"/"+row.partition()+"/"+row.offset(),
                row.value() == null ? null : row.value().replace("\0","\\u0000"),failure.getMessage());
            return null;
        }
        return Map.of("event_id",event.id(),"cell_id",event.cellId(),"aggregate_id",event.aggregateId(),
            "version",event.version(),"payload",event.payload(),"kind",event.kind(),"topic",row.topic(),
            "partition_id",row.partition(),"offset_id",row.offset(),"ordinal",ordinal);
    }

    private void apply(List<Map<String,Object>> events) {
        if (events.isEmpty()) return;
        db.sql.update("""
            WITH events AS (
                SELECT DISTINCT ON (event_id) *
                FROM jsonb_to_recordset(?::jsonb) AS r(event_id uuid,cell_id text,aggregate_id text,
                    version bigint,payload jsonb,kind text,topic text,partition_id integer,offset_id bigint,ordinal integer)
                ORDER BY event_id,ordinal
            ), admitted AS (
                INSERT INTO reporting_inbox(namespace,event_id,topic,partition_id,offset_id)
                SELECT ?,event_id,topic,partition_id,offset_id FROM events
                ON CONFLICT DO NOTHING RETURNING event_id
            ), latest AS (
                SELECT DISTINCT ON (e.cell_id,e.aggregate_id) e.*
                FROM events e JOIN admitted USING(event_id) WHERE e.kind='EXPLANATION'
                ORDER BY e.cell_id,e.aggregate_id,e.version DESC,e.ordinal
            )
            INSERT INTO reporting_view(namespace,cell_id,deposit_id,version,snapshot)
            SELECT ?,e.cell_id,e.aggregate_id,e.version,
                CASE WHEN e.payload->>'snapshot_ref'='true' THEN h.snapshot ELSE e.payload END
            FROM latest e LEFT JOIN deposit_explanation h
                ON (h.cell_id,h.deposit_id,h.version)=(e.cell_id,e.aggregate_id,e.version)
            ON CONFLICT(namespace,cell_id,deposit_id) DO UPDATE SET version=excluded.version,
                snapshot=excluded.snapshot,projected_at=clock_timestamp() WHERE reporting_view.version<excluded.version
            """,Json.write(events),namespace,namespace);
    }

    private OutboxPublisher.Event decode(String raw) {
        if (raw == null) throw new IllegalArgumentException("Tombstone has no settlement event");
        JsonNode value = Json.read(raw);
        if (value == null || !value.isObject() || !value.path("version").isIntegralNumber() ||
            !value.path("version").canConvertToLong() || value.path("version").asLong() < 1)
            throw new IllegalArgumentException("Invalid settlement event envelope");
        var id = UUID.fromString(value.path("id").asText());
        String kind = value.path("kind").asText();
        String key = value.path("aggregate_id").asText();
        JsonNode payload = value.path("payload");
        long version = value.path("version").asLong();
        if (!db.cell.equals(value.path("cell_id").asText()) || !Set.of("JOURNAL","EXPLANATION").contains(kind) || !payload.isObject())
            throw new IllegalArgumentException("Unknown cell, event kind, or missing payload");
        if ("EXPLANATION".equals(kind) && (!Source.requireId(key).equals(payload.path("deposit_id").asText()) ||
            !payload.path("version").isIntegralNumber() || version != payload.path("version").asLong()))
            throw new IllegalArgumentException("Explanation version or deposit ID disagrees");
        return new OutboxPublisher.Event(id,db.cell,kind,key,version,payload);
    }

    Set<UUID> frontier() {
        return new HashSet<>(db.sql.queryForList("""
            SELECT id FROM outbox WHERE cell_id=? AND destination='KAFKA'
            EXCEPT SELECT event_id FROM reporting_inbox WHERE namespace=?
            EXCEPT SELECT event_id FROM reporting_checkpoint WHERE namespace=?
            """,UUID.class,db.cell,namespace,namespace));
    }

    static long mismatches(Db db, String namespace) {
        return db.count("""
            WITH authoritative AS (
                SELECT l.cell_id,l.deposit_id,l.version,e.snapshot FROM latest_explanation l JOIN deposit_explanation e
                USING(cell_id,deposit_id,version) WHERE l.cell_id=?
            ), projected AS (
                SELECT cell_id,deposit_id,version,snapshot FROM reporting_view WHERE cell_id=? AND namespace=?
            )
            SELECT count(*) FROM authoritative a FULL JOIN projected p USING(cell_id,deposit_id)
            WHERE (a.version,a.snapshot) IS DISTINCT FROM (p.version,p.snapshot)
            """,db.cell,db.cell,namespace);
    }

    static void seedAuthoritative(Db db, String namespace) {
        db.tx(() -> {
            db.sql.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
            db.sql.update("""
                INSERT INTO reporting_checkpoint(namespace,event_id)
                SELECT ?,id FROM outbox WHERE cell_id=? AND destination='KAFKA'
                ON CONFLICT DO NOTHING
                """,namespace,db.cell);
            db.sql.update("""
                INSERT INTO reporting_view(namespace,cell_id,deposit_id,version,snapshot)
                SELECT ?,l.cell_id,l.deposit_id,l.version,e.snapshot FROM latest_explanation l JOIN deposit_explanation e
                USING(cell_id,deposit_id,version) WHERE l.cell_id=?
                ON CONFLICT(namespace,cell_id,deposit_id) DO UPDATE SET version=excluded.version,
                    snapshot=excluded.snapshot,projected_at=clock_timestamp() WHERE reporting_view.version<excluded.version
                """,namespace,db.cell);
            return null;
        });
    }

    @Override public void close() { consumer.close(Duration.ofSeconds(5)); }
}
