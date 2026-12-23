package com.ordersaga.inventory;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin.NewTopics;

/** Every topic this service uses, including those it only reads, so services can start in any order. */
@Configuration(proxyBeanMethods = false)
public class Topics {

    public static final String ORDER_CREATED = "order-created";
    public static final String STOCK_RESERVED = "stock-reserved";
    public static final String STOCK_REJECTED = "stock-rejected";
    public static final String PAYMENT_FAILED = "payment-failed";

    /** Spring Kafka's default suffix for dead-letter topics. */
    public static final String DLT = "-dlt";

    @Bean
    NewTopics kafkaTopics() {
        return new NewTopics(topic(ORDER_CREATED), topic(STOCK_RESERVED), topic(STOCK_REJECTED),
                topic(PAYMENT_FAILED), topic(ORDER_CREATED + DLT), topic(PAYMENT_FAILED + DLT));
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(3).replicas(1).build();
    }
}
