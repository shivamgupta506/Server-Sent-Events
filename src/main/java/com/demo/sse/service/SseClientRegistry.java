package com.demo.sse.service;

import com.demo.sse.model.SseEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Central registry for all active SSE connections.
 *
 * Uses ConcurrentHashMap for thread-safe client management.
 * Each client gets a unique ID and an SseEmitter.
 * Supports topic-based subscriptions (rooms/channels).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SseClientRegistry {

    private final ObjectMapper objectMapper;

    // clientId -> SseEmitter
    private final Map<String, SseEmitter> clients = new ConcurrentHashMap<>();

    // topic -> set of clientIds subscribed to that topic
    private final Map<String, Set<String>> topicSubscriptions = new ConcurrentHashMap<>();

    // clientId -> set of topics they're subscribed to
    private final Map<String, Set<String>> clientTopics = new ConcurrentHashMap<>();

    private final AtomicInteger totalConnections = new AtomicInteger(0);
    private final AtomicInteger totalDisconnections = new AtomicInteger(0);

    /**
     * Register a new SSE client.
     * Timeout = 0L means no server-side timeout (client reconnects handle it).
     */
    public String registerClient(long timeoutMillis) {
        String clientId = UUID.randomUUID().toString().substring(0, 8);
        SseEmitter emitter = new SseEmitter(timeoutMillis);

        // Cleanup callbacks
        emitter.onCompletion(() -> {
            log.info("SSE client {} completed (connection closed normally)", clientId);
            removeClient(clientId);
        });

        emitter.onTimeout(() -> {
            log.warn("SSE client {} timed out after {}ms", clientId, timeoutMillis);
            emitter.complete();
            removeClient(clientId);
        });

        emitter.onError(ex -> {
            log.error("SSE client {} error: {}", clientId, ex.getMessage());
            removeClient(clientId);
        });

        clients.put(clientId, emitter);
        totalConnections.incrementAndGet();
        log.info("SSE client {} registered. Active clients: {}", clientId, clients.size());
        return clientId;
    }

    /**
     * Get the emitter for a specific client.
     */
    public SseEmitter getEmitter(String clientId) {
        return clients.get(clientId);
    }

    /**
     * Subscribe a client to a topic/channel.
     */
    public void subscribe(String clientId, String topic) {
        topicSubscriptions.computeIfAbsent(topic, k -> new CopyOnWriteArraySet<>()).add(clientId);
        clientTopics.computeIfAbsent(clientId, k -> new CopyOnWriteArraySet<>()).add(topic);
        log.debug("Client {} subscribed to topic '{}'", clientId, topic);
    }

    /**
     * Send an event to a specific client.
     */
    public boolean sendToClient(String clientId, SseEvent event) {
        SseEmitter emitter = clients.get(clientId);
        if (emitter == null) {
            log.warn("Client {} not found, skipping send", clientId);
            return false;
        }
        return doSend(clientId, emitter, event);
    }

    /**
     * Broadcast an event to ALL connected clients.
     */
    public void broadcast(SseEvent event) {
        log.debug("Broadcasting event type '{}' to {} clients", event.getType(), clients.size());
        clients.forEach((clientId, emitter) -> doSend(clientId, emitter, event));
    }

    /**
     * Publish an event to all clients subscribed to a topic.
     */
    public void publishToTopic(String topic, SseEvent event) {
        Set<String> subscribers = topicSubscriptions.getOrDefault(topic, Set.of());
        log.debug("Publishing to topic '{}': {} subscribers", topic, subscribers.size());
        subscribers.forEach(clientId -> sendToClient(clientId, event));
    }

    /**
     * Remove client and clean up all subscriptions.
     */
    public void removeClient(String clientId) {
        clients.remove(clientId);
        Set<String> topics = clientTopics.remove(clientId);
        if (topics != null) {
            topics.forEach(topic -> {
                Set<String> subs = topicSubscriptions.get(topic);
                if (subs != null) subs.remove(clientId);
            });
        }
        totalDisconnections.incrementAndGet();
        log.info("Client {} removed. Active clients: {}", clientId, clients.size());
    }

    /**
     * Core send method with error handling.
     * Removes dead clients automatically.
     */
    private boolean doSend(String clientId, SseEmitter emitter, SseEvent event) {
        try {
            String json = objectMapper.writeValueAsString(event);
            emitter.send(
                SseEmitter.event()
                    .id(event.getId() != null ? event.getId() : String.valueOf(System.currentTimeMillis()))
                    .name(event.getType())   // SSE event name (used by EventSource.addEventListener)
                    .data(json)
                    .reconnectTime(3000)     // Tell client to retry after 3s on disconnect
            );
            return true;
        } catch (IOException e) {
            log.error("Failed to send to client {}: {}. Removing.", clientId, e.getMessage());
            removeClient(clientId);
            return false;
        }
    }

    // Stats
    public int getActiveClientCount() { return clients.size(); }
    public int getTotalConnections() { return totalConnections.get(); }
    public int getTotalDisconnections() { return totalDisconnections.get(); }
    public Set<String> getTopics() { return topicSubscriptions.keySet(); }
    public Map<String, Integer> getTopicStats() {
        Map<String, Integer> stats = new ConcurrentHashMap<>();
        topicSubscriptions.forEach((topic, subs) -> stats.put(topic, subs.size()));
        return stats;
    }
}
