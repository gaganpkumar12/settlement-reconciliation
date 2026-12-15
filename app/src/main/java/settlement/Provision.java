package settlement;

import org.apache.kafka.clients.admin.*;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

final class Provision {
    private Provision() {}

    static void roles(Db db) throws java.io.IOException {
        // Credentials are injected by Secrets Manager. PostgreSQL's format quotes role passwords as literals.
        db.tx(() -> {
            for (String role : List.of("api","import","publisher","report")) {
                String username = "settlement_"+role;
                String password = Settings.get("DB_ROLE_"+role.toUpperCase(Locale.ROOT),"");
                if (password.length() < 24) throw new IllegalArgumentException("Missing password for "+username);
                String ddl = db.string("SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', ?::text, ?::text)",username,password);
                if (db.count("SELECT count(*) FROM pg_roles WHERE rolname=?",username)==0) db.sql.execute(ddl);
                else db.sql.execute(db.string("SELECT format('ALTER ROLE %I LOGIN PASSWORD %L', ?::text, ?::text)",username,password));
                String grant = db.string("SELECT format('GRANT %I TO %I WITH ADMIN OPTION', ?::text, current_user)",username);
                db.sql.execute(grant);
            }
            return null;
        });
        try (var script = Provision.class.getResourceAsStream("/access.sql")) {
            if (script == null) throw new IllegalStateException("Database grants are missing from the package");
            String sql = new String(script.readAllBytes(),StandardCharsets.UTF_8);
            db.tx(() -> { db.sql.execute(sql); return null; });
        }
    }

    static void topic(int partitions, short replication, short minIsr) throws Exception {
        if (partitions < 1 || replication < 1 || minIsr < 1 || minIsr > replication)
            throw new IllegalArgumentException("Invalid Kafka topic configuration");
        try (Admin admin = Admin.create(Settings.kafka())) {
            try {
                admin.createTopics(List.of(new NewTopic(Settings.topic(),partitions,replication)
                    .configs(Map.of("min.insync.replicas",Short.toString(minIsr),"retention.ms","604800000")))).all()
                    .get(60,TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException)) throw e;
            }
            var description = admin.describeTopics(List.of(Settings.topic())).allTopicNames().get(30,TimeUnit.SECONDS).get(Settings.topic());
            if (description.partitions().size() < partitions ||
                description.partitions().stream().anyMatch(p -> p.replicas().size() < replication))
                throw new IllegalStateException("Existing topic does not satisfy the configured durability or partition count");
        }
    }
}
