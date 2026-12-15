package settlement;

import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CountDownLatch;

/** Standalone KRaft test process for development hosts without a container runtime. */
public final class LocalBroker {
    public static void main(String[] args) throws Exception {
        if (args.length < 2) throw new IllegalArgumentException("Specify a bootstrap output file and topic names");
        var broker = new EmbeddedKafkaKraftBroker(1,6,Arrays.copyOfRange(args,1,args.length));
        broker.brokerProperties(Map.of("auto.create.topics.enable","false","group.initial.rebalance.delay.ms","0"));
        broker.afterPropertiesSet();
        Runtime.getRuntime().addShutdownHook(new Thread(broker::destroy));
        Files.writeString(Path.of(args[0]),broker.getBrokersAsString(),StandardOpenOption.CREATE_NEW);
        new CountDownLatch(1).await();
    }
}
