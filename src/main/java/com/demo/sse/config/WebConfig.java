package com.demo.sse.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.UrlBasedCorsConfigurationSource;
import org.springframework.web.filter.CorsFilter;
import org.springframework.web.servlet.config.annotation.AsyncSupportConfigurer;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.util.List;

/**
 * Web configuration for SSE production setup.
 *
 * Key concerns:
 * 1. CORS — SSE connections from browsers need CORS headers
 * 2. Async thread pool — SSE uses async request processing
 * 3. Timeout — Long enough for persistent connections
 */
@Configuration
public class WebConfig implements WebMvcConfigurer {

    /**
     * Async executor for SSE requests.
     * Each SSE connection holds a thread for its lifetime — size pool appropriately.
     */
    @Bean
    public ThreadPoolTaskExecutor sseTaskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(10);
        executor.setMaxPoolSize(200);      // Max concurrent SSE connections
        executor.setQueueCapacity(50);
        executor.setThreadNamePrefix("sse-async-");
        executor.setKeepAliveSeconds(60);
        executor.initialize();
        return executor;
    }

    @Override
    public void configureAsyncSupport(AsyncSupportConfigurer configurer) {
        configurer.setTaskExecutor(sseTaskExecutor());
        configurer.setDefaultTimeout(1800000L); // 30 minutes
    }

    /**
     * Global CORS config — required for browser SSE (EventSource API).
     * In production: restrict allowedOrigins to your domain.
     */
    @Bean
    public CorsFilter corsFilter() {
        CorsConfiguration config = new CorsConfiguration();
        config.setAllowedOriginPatterns(List.of("*"));
        config.setAllowedMethods(List.of("GET", "POST", "PUT", "DELETE", "OPTIONS"));
        config.setAllowedHeaders(List.of("*"));
        config.setExposedHeaders(List.of("Content-Type", "Cache-Control", "Last-Event-ID"));
        config.setAllowCredentials(false);
        config.setMaxAge(3600L);

        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/**", config);
        return new CorsFilter(source);
    }
}
