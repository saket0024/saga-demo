package com.saga.shipping.domain;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "shipments")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Shipment {
    @Id
    private UUID id;
    private UUID sagaId;
    private UUID orderId;
    private String trackingNumber;

    @Enumerated(EnumType.STRING)
    private ShipmentStatus status;

    private Instant createdAt;
    @PrePersist
    void onCreate() { createdAt = Instant.now(); }
}
