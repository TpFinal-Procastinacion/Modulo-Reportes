package com.mtn.reportes.repository;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.function.Supplier;

/**
 * Reintenta una escritura en la base de reportes ante fallos pasajeros, con espera creciente
 * (500 ms, 1 s, 2 s...). Si se agotan los intentos se propaga la excepción y el consumidor
 * manda el mensaje a la cola de fallidos.
 */
@Slf4j
@Component
public class StoreRetry {

    private final int maxAttempts;
    private final long initialBackoffMs;

    public StoreRetry(@Value("${reportes.retry.max-attempts:3}") int maxAttempts,
                      @Value("${reportes.retry.initial-backoff-ms:500}") long initialBackoffMs) {
        this.maxAttempts = Math.max(1, maxAttempts);
        this.initialBackoffMs = Math.max(0, initialBackoffMs);
    }

    public <T> T call(String operation, Supplier<T> write) {
        long backoffMs = initialBackoffMs;
        for (int attempt = 1; ; attempt++) {
            try {
                return write.get();
            } catch (RuntimeException e) {
                if (attempt >= maxAttempts || Thread.currentThread().isInterrupted()) {
                    throw e;
                }
                log.warn("Fallo pasajero guardando evento: {} attempt={}/{} retryInMs={} error={}",
                        operation, attempt, maxAttempts, backoffMs, e.getMessage());
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
                backoffMs *= 2;
            }
        }
    }
}
