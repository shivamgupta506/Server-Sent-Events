package com.demo.sse.service;

import com.demo.sse.model.SseEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.Random;
import java.util.UUID;

/**
 * Simulates streaming system logs in real-time.
 * Publishes log entries every 2 seconds to "logs" topic.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class LogStreamService {

    private final SseClientRegistry registry;
    private final Random random = new Random();

    private final List<String[]> logTemplates = List.of(
        new String[]{"INFO",    "User authentication successful for user_id={}"},
        new String[]{"INFO",    "Cache hit ratio: {}% — serving from Redis"},
        new String[]{"DEBUG",   "DB query executed in {}ms — SELECT * FROM orders"},
        new String[]{"INFO",    "Payment processed: ${}. Transaction ID: TXN-{}"},
        new String[]{"WARN",    "High memory usage detected: {}% of heap allocated"},
        new String[]{"INFO",    "Scheduled job 'cleanup' completed in {}ms"},
        new String[]{"ERROR",   "Connection pool exhausted! Active: {}/50"},
        new String[]{"INFO",    "API request: GET /api/v2/users — 200 OK ({}ms)"},
        new String[]{"WARN",    "Rate limit approaching for IP 192.168.{}.{}"},
        new String[]{"INFO",    "Email sent to user@example.com via SendGrid ({}ms)"},
        new String[]{"DEBUG",   "Kafka message consumed from topic 'orders': offset={}"},
        new String[]{"ERROR",   "Failed to connect to external service after {} retries"},
        new String[]{"INFO",    "New WebSocket connection established. Total: {} active"},
        new String[]{"WARN",    "Slow query detected ({}ms): check index on orders.created_at"},
        new String[]{"INFO",    "Health check passed. Services: DB✓ Cache✓ Queue✓"}
    );

    @Scheduled(fixedDelay = 2000)
    public void publishLog() {
        String[] template = logTemplates.get(random.nextInt(logTemplates.size()));
        String level = template[0];
        String msg = fillTemplate(template[1]);

        String severity = switch (level) {
            case "ERROR" -> "ERROR";
            case "WARN"  -> "WARN";
            case "DEBUG" -> "INFO";
            default      -> "INFO";
        };

        SseEvent event = SseEvent.builder()
            .id(UUID.randomUUID().toString())
            .type("log")
            .message("[" + level + "] " + msg)
            .severity(severity)
            .timestamp(Instant.now())
            .build();

        registry.publishToTopic("logs", event);
    }

    private String fillTemplate(String template) {
        return template
            .replaceFirst("\\{\\}", String.valueOf(random.nextInt(1000)))
            .replaceFirst("\\{\\}", String.valueOf(random.nextInt(9999)));
    }
}
