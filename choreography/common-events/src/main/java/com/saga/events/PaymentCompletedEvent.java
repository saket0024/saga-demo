package com.saga.events;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentCompletedEvent {
    private UUID sagaId;
    private UUID orderId;
    private UUID paymentId;
    private BigDecimal amount;
    // Passed through so downstream services don't need to re-query order
    private String productId;
    private int quantity;
}
