package com.demo.sse.model;

import lombok.Builder;
import lombok.Data;

import java.time.Instant;

@Data
@Builder
public class StockTick {
    private String symbol;
    private double price;
    private double change;
    private double changePercent;
    private long volume;
    private Instant timestamp;
}
