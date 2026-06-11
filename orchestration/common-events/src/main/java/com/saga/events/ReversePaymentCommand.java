package com.saga.events;

import lombok.*;

import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ReversePaymentCommand {
    private UUID sagaId;
    private UUID orderId;
    private UUID paymentId;
}
