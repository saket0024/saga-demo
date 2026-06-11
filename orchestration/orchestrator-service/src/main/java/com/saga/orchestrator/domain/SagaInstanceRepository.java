package com.saga.orchestrator.domain;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface SagaInstanceRepository extends JpaRepository<SagaInstance, UUID> {
    java.util.Optional<SagaInstance> findByOrderId(UUID orderId);
}
