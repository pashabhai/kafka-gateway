package com.example.kafkagateway.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    NewTopic kafkaGatewayTopic(@Value("${app.topics.gateway}") String topic,
                               @Value("${app.partition-count}") int partitions) {
        return TopicBuilder.name(topic)
                .partitions(partitions)
                .replicas(1)
                .build();
    }

    @Bean
    NewTopic shortmadeTopic(@Value("${app.topics.shortmade}") String topic,
                            @Value("${app.partition-count}") int partitions) {
        return TopicBuilder.name(topic)
                .partitions(partitions)
                .replicas(1)
                .build();
    }

    @Bean
    NewTopic longdoTopic(@Value("${app.topics.longdo}") String topic,
                         @Value("${app.partition-count}") int partitions) {
        return TopicBuilder.name(topic)
                .partitions(partitions)
                .replicas(1)
                .build();
    }
}
