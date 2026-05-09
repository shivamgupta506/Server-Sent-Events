package com.demo.sse.controller;

import com.demo.sse.model.SseEvent;
import com.demo.sse.service.SseClientRegistry;
import com.demo.sse.service.StockMarketService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Production SSE Controller.
 *
 * Endpoints:
 *  GET  /sse/subscribe          — Subscribe to SSE stream (returns clientId in first event)
 *  POST /sse/subscribe/{topic}  — Subscribe existing client to a topic
 *  POST /sse/publish/notify     — Send a notification to a specific client
 *  POST /sse/publish/broadcast  — Broadcast a message to all clients
 *  GET  /sse/stats              — Server stats (active clients, topics, etc.)
 */
@Slf4j
@RestController
@RequestMapping("/sse")
@RequiredArgsConstructor
@CrossOrigin(origins = "*") // Allow browser connections
public class SseController {

    private final SseClientRegistry registry;
    private final StockMarketService stockMarketService;

    // ─────────────────────────────────────────────────────────
    // SUBSCRIBE — Main SSE connection endpoint
    // ─────────────────────────────────────────────────────────

    /**
     * Client opens a long-lived SSE connection here.
     *
     * Response headers automatically set by Spring:
     *   Content-Type: text/event-stream
     *   Cache-Control: no-cache
     *   Connection: keep-alive
     *
     * @param topics  Comma-separated topics to subscribe to (e.g., "stocks,logs")
     * @param timeout Connection timeout in ms (default: 30 minutes)
     */
    @GetMapping(value = "/subscribe", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter subscribe(
            @RequestParam(defaultValue = "stocks,logs") String topics,
            @RequestParam(defaultValue = "1800000") long timeout
    ) {
        // 1. Register client and get unique ID
        String clientId = registry.registerClient(timeout);
        SseEmitter emitter = registry.getEmitter(clientId);

        // 2. Subscribe to requested topics
        List.of(topics.split(",")).stream()
            .map(String::trim)
            .filter(t -> !t.isBlank())
            .forEach(topic -> registry.subscribe(clientId, topic));

        // 3. Send CONNECTED event immediately (gives client their ID)
        try {
            SseEvent connected = SseEvent.builder()
                .id(UUID.randomUUID().toString())
                .type("connected")
                .clientId(clientId)
                .message("Connected to SSE stream. Topics: " + topics)
                .data(Map.of(
                    "clientId",      clientId,
                    "topics",        List.of(topics.split(",")),
                    "serverTime",    Instant.now().toString(),
                    "stockPrices",   stockMarketService.getCurrentPrices()
                ))
                .timestamp(Instant.now())
                .build();

            String json = new com.fasterxml.jackson.databind.ObjectMapper().registerModule(new JavaTimeModule())
                .writeValueAsString(connected);

            emitter.send(
                SseEmitter.event()
                    .id("0")
                    .name("connected")
                    .data(json)
                    .reconnectTime(3000)
            );
        } catch (IOException e) {
            log.error("Failed to send connected event to {}", clientId, e);
            registry.removeClient(clientId);
        }

        log.info("Client {} subscribed to topics: {}", clientId, topics);
        return emitter;
    }

    // ─────────────────────────────────────────────────────────
    // PUBLISH — Send events to clients
    // ─────────────────────────────────────────────────────────

    /**
     * Send a notification to a specific client by clientId.
     */
    @PostMapping("/publish/notify/{clientId}")
    public ResponseEntity<Map<String, Object>> notifyClient(
            @PathVariable String clientId,
            @RequestBody Map<String, String> body
    ) {
        String message = body.getOrDefault("message", "Hello from server!");
        String severity = body.getOrDefault("severity", "INFO");

        SseEvent event = SseEvent.builder()
            .id(UUID.randomUUID().toString())
            .type("notification")
            .clientId(clientId)
            .message(message)
            .severity(severity)
            .timestamp(Instant.now())
            .build();

        boolean sent = registry.sendToClient(clientId, event);
        return ResponseEntity.ok(Map.of(
            "sent",     sent,
            "clientId", clientId,
            "message",  message
        ));
    }

    /**
     * Broadcast a message to ALL connected clients.
     */
    @PostMapping("/publish/broadcast")
    public ResponseEntity<Map<String, Object>> broadcast(
            @RequestBody Map<String, String> body
    ) {
        String message = body.getOrDefault("message", "Broadcast message!");
        String severity = body.getOrDefault("severity", "INFO");

        SseEvent event = SseEvent.builder()
            .id(UUID.randomUUID().toString())
            .type("broadcast")
            .message(message)
            .severity(severity)
            .timestamp(Instant.now())
            .build();

        registry.broadcast(event);
        return ResponseEntity.ok(Map.of(
            "broadcast",    true,
            "activeClients", registry.getActiveClientCount(),
            "message",      message
        ));
    }

    /**
     * Publish a message to a specific topic/channel.
     */
    @PostMapping("/publish/topic/{topic}")
    public ResponseEntity<Map<String, Object>> publishToTopic(
            @PathVariable String topic,
            @RequestBody Map<String, String> body
    ) {
        String message = body.getOrDefault("message", "Topic message!");

        SseEvent event = SseEvent.builder()
            .id(UUID.randomUUID().toString())
            .type("notification")
            .message("[" + topic.toUpperCase() + "] " + message)
            .severity("INFO")
            .timestamp(Instant.now())
            .build();

        registry.publishToTopic(topic, event);
        return ResponseEntity.ok(Map.of("topic", topic, "message", message));
    }

    // ─────────────────────────────────────────────────────────
    // STATS
    // ─────────────────────────────────────────────────────────

    @GetMapping("/stats")
    public ResponseEntity<Map<String, Object>> stats() {
        return ResponseEntity.ok(Map.of(
            "activeClients",       registry.getActiveClientCount(),
            "totalConnections",    registry.getTotalConnections(),
            "totalDisconnections", registry.getTotalDisconnections(),
            "topics",              registry.getTopicStats(),
            "serverTime",          Instant.now().toString()
        ));
    }

    @GetMapping("/stocks/prices")
    public ResponseEntity<Map<String, Double>> stockPrices() {
        return ResponseEntity.ok(stockMarketService.getCurrentPrices());
    }
}
