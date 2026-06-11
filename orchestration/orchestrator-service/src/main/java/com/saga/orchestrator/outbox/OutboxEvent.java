package com.saga.orchestrator.outbox;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;
import java.util.UUID;

/**
 * Outbox pattern: orchestrator writes a command to this table AND updates saga state
 * in the same local DB transaction. A background poller then reads unpublished rows
 * and sends them to Kafka — guaranteeing at-least-once delivery without dual-write risk.
 */
@Entity
@Table(name = "outbox_events")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.AUTO)
    private UUID id;

    private UUID sagaId;
    private String topic;
    private String messageKey;

    @Column(columnDefinition = "TEXT")
    private String payload;   // JSON-serialized command

    private boolean published;
    private Instant createdAt;
    private Instant publishedAt;

    @PrePersist
    void onCreate() { createdAt = Instant.now(); published = false; }
}
