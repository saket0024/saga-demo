package com.saga.events;

import lombok.*;

import java.math.BigDecimal;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ProcessPaymentCommand {
    private UUID sagaId;
    private UUID orderId;
    private UUID customerId;
    private BigDecimal amount;
}
