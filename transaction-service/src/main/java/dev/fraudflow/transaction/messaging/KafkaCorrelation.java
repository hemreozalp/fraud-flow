package dev.fraudflow.transaction.messaging;

import org.slf4j.MDC;

import java.util.UUID;

final class KafkaCorrelation {
    private KafkaCorrelation() {
    }

    static void run(UUID correlationId, Runnable action) {
        if (correlationId != null) {
            MDC.put("correlationId", correlationId.toString());
        }
        try {
            action.run();
        } finally {
            MDC.remove("correlationId");
        }
    }
}
