package com.demo.sse.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;

import java.time.Instant;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SseEvent {

    private String id;
    private String type;       // notification | stock | log | heartbeat | broadcast
    private Object data;
    private String message;
    private Instant timestamp;
    private String clientId;
    private String severity;   // INFO | WARN | ERROR | SUCCESS
}
