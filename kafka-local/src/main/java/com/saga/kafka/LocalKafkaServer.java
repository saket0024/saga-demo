package com.saga.kafka;

import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

/**
 * Starts a real Kafka broker on localhost:9092 without Docker.
 * Run this first, then start the saga services normally.
 *
 * Uses spring-kafka-test's EmbeddedKafkaBroker — the same broker
 * used in integration tests, running as a long-lived process.
 */
@SpringBootApplication
public class LocalKafkaServer {

    public static void main(String[] args) {
        SpringApplication.run(LocalKafkaServer.class, args);
    }

    @Bean(initMethod = "afterPropertiesSet", destroyMethod = "destroy")
    public EmbeddedKafkaBroker embeddedKafkaBroker() {
        EmbeddedKafkaBroker broker = new EmbeddedKafkaBroker(
                1,      // number of brokers
                true,   // controlled shutdown
                1,      // partitions per topic
                // Pre-declare all topics used by both variants:
                "choreography.order.created",
                "choreography.payment.completed",
                "choreography.payment.failed",
                "choreography.inventory.reserved",
                "choreography.inventory.failed",
                "choreography.shipping.scheduled",
                "choreography.shipping.failed",
                "choreography.payment.reversed",
                "choreography.inventory.released",
                "orch.cmd.payment.process",
                "orch.cmd.payment.reverse",
                "orch.cmd.inventory.reserve",
                "orch.cmd.inventory.release",
                "orch.cmd.shipping.schedule",
                "orch.reply.payment",
                "orch.reply.inventory",
                "orch.reply.shipping"
        );
        broker.kafkaPorts(9092);
        return broker;
    }
}
