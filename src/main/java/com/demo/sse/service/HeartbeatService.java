package com.demo.sse.service;

import com.demo.sse.model.SseEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Map;

/**
 * Sends periodic heartbeat events to ALL connected clients.
 *
 * WHY: Proxies and firewalls kill idle HTTP connections after 30-60s.
 * A heartbeat comment every 15s keeps the connection alive.
 *
 * Also sends server stats so the UI can show live connection metrics.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HeartbeatService {

    private final SseClientRegistry registry;

    @Scheduled(fixedDelay = 15000)
    public void sendHeartbeat() {
        if (registry.getActiveClientCount() == 0) return;

        SseEvent heartbeat = SseEvent.builder()
            .type("heartbeat")
            .data(Map.of(
                "activeClients",       registry.getActiveClientCount(),
                "totalConnections",    registry.getTotalConnections(),
                "totalDisconnections", registry.getTotalDisconnections(),
                "topics",              registry.getTopicStats(),
                "serverTime",          Instant.now().toString()
            ))
            .timestamp(Instant.now())
            .build();

        registry.broadcast(heartbeat);
        log.debug("Heartbeat sent to {} clients", registry.getActiveClientCount());
    }
}
