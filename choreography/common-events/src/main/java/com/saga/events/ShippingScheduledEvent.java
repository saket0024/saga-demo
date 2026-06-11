package com.saga.events;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ShippingScheduledEvent {
    private UUID sagaId;
    private UUID orderId;
    private UUID shipmentId;
    private String trackingNumber;
}
