package com.saga.events;

import lombok.*;

import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ReserveInventoryCommand {
    private UUID sagaId;
    private UUID orderId;
    private String productId;
    private int quantity;
}
