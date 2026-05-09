package com.demo.sse.service;

import com.demo.sse.model.SseEvent;
import com.demo.sse.model.StockTick;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Simulates live stock market data.
 * Publishes price ticks every 1.5 seconds to "stocks" topic.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class StockMarketService {

    private final SseClientRegistry registry;
    private final Random random = new Random();

    // Symbol -> current price
    private final Map<String, Double> prices = new ConcurrentHashMap<>(Map.of(
        "AAPL", 185.50,
        "GOOGL", 141.20,
        "TSLA", 245.80,
        "MSFT", 415.30,
        "AMZN", 178.90
    ));

    // Symbol -> previous price (for change calculation)
    private final Map<String, Double> prevPrices = new ConcurrentHashMap<>(prices);

    private final List<String> symbols = List.of("AAPL", "GOOGL", "TSLA", "MSFT", "AMZN");

    @Scheduled(fixedDelay = 1500)
    public void publishTick() {
        // Pick a random stock to update
        String symbol = symbols.get(random.nextInt(symbols.size()));
        double prev = prices.get(symbol);

        // Simulate price movement: ±2%
        double change = prev * (random.nextDouble() * 0.04 - 0.02);
        double newPrice = Math.max(1.0, prev + change);
        prices.put(symbol, newPrice);

        double priceChange = newPrice - prevPrices.get(symbol);
        double pctChange = (priceChange / prevPrices.get(symbol)) * 100;
        prevPrices.put(symbol, newPrice);

        StockTick tick = StockTick.builder()
            .symbol(symbol)
            .price(Math.round(newPrice * 100.0) / 100.0)
            .change(Math.round(priceChange * 100.0) / 100.0)
            .changePercent(Math.round(pctChange * 100.0) / 100.0)
            .volume((long)(random.nextInt(900000) + 100000))
            .timestamp(Instant.now())
            .build();

        SseEvent event = SseEvent.builder()
            .id(UUID.randomUUID().toString())
            .type("stock")
            .data(tick)
            .timestamp(Instant.now())
            .build();

        registry.publishToTopic("stocks", event);
    }

    public Map<String, Double> getCurrentPrices() {
        return Map.copyOf(prices);
    }
}
