package com.rahulkonduru.kafka_health_indicator.health;

import org.apache.kafka.common.Metric;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class KafkaHealthIndicator extends AbstractHealthIndicator {

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Override
    protected void doHealthCheck(Health.Builder builder) throws Exception {
        if(isConsumerHealthy() && isProducerHealthy()) {
            builder.up();
        } else {
            builder.down();
        }
    }

    private boolean isConsumerHealthy() {
        Metric metric = kafkaListenerEndpointRegistry.getListenerContainers().stream()
                .flatMap(container -> container.metrics().values().stream())
                .flatMap(metricsMap -> metricsMap.entrySet().stream())
                .filter(entry -> "connection-count".equalsIgnoreCase(entry.getKey().name()))
                .map(Map.Entry::getValue)
                .findFirst()
                .orElseThrow();
        return (Double)metric.metricValue() != 0;
    }

    private boolean isProducerHealthy() {
        Metric metric = kafkaTemplate.metrics().entrySet().stream()
                .filter(es -> "connection-count".equalsIgnoreCase(es.getKey().name()))
                .map(Map.Entry::getValue)
                .findFirst()
                .orElseThrow();
        return (Double)metric.metricValue() != 0;
    }
}
