package com.ordersaga.orders;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration(proxyBeanMethods = false)
public class Topics {

    public static final String ORDER_CREATED = "order-created";

    @Bean
    NewTopic orderCreated() {
        return TopicBuilder.name(ORDER_CREATED).partitions(3).replicas(1).build();
    }
}
