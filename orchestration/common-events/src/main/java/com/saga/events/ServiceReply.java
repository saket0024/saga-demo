package com.saga.events;

import lombok.*;

import java.util.UUID;

/**
 * Generic reply envelope. Each service sends this back to the orchestrator.
 * The 'type' field distinguishes which step replied and whether it succeeded.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ServiceReply {

    public enum ReplyType {
        PAYMENT_SUCCESS, PAYMENT_FAILURE,
        PAYMENT_REVERSED,
        INVENTORY_SUCCESS, INVENTORY_FAILURE,
        INVENTORY_RELEASED,
        SHIPPING_SUCCESS, SHIPPING_FAILURE
    }

    private UUID sagaId;
    private UUID orderId;
    private ReplyType type;

    // Optional correlation IDs for the created resources
    private UUID resourceId;    // paymentId, reservationId, shipmentId
    private String trackingNumber;
    private String failureReason;
}
