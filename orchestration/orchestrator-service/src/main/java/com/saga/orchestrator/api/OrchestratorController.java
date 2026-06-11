package com.saga.orchestrator.api;

import com.saga.orchestrator.domain.SagaInstance;
import com.saga.orchestrator.domain.SagaInstanceRepository;
import com.saga.orchestrator.domain.SagaManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
@Slf4j
public class OrchestratorController {

    private final SagaManager sagaManager;
    private final SagaInstanceRepository sagaInstanceRepository;

    @PostMapping
    public ResponseEntity<SagaInstance> createOrder(@RequestBody CreateOrderRequest req) {
        UUID orderId = UUID.randomUUID();
        log.info("[ORCHESTRATION] POST /orders — creating saga for orderId={}", orderId);

        SagaInstance saga = sagaManager.startSaga(
                orderId,
                req.getCustomerId(),
                req.getProductId(),
                req.getQuantity(),
                req.getAmount()
        );
        return ResponseEntity.ok(saga);
    }

    @GetMapping("/{orderId}/saga-status")
    public ResponseEntity<SagaInstance> getSagaStatus(@PathVariable UUID orderId) {
        return sagaInstanceRepository.findByOrderId(orderId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }
}
