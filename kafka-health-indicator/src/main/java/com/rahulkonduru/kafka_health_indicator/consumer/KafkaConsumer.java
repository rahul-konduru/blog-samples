package com.rahulkonduru.kafka_health_indicator.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class KafkaConsumer {

    @KafkaListener(topics = {"kafka-topic"})
    public void listen(String message) {
        //receive the message
    }
}
