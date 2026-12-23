package com.ordersaga.inventory;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import tools.jackson.core.JacksonException;

/**
 * Retries a failed event with growing pauses, then moves it to "&lt;topic&gt;-dlt". Later events on the
 * same partition wait during the retries, which keeps each order's events in sequence.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaErrorHandling implements RetryListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandling.class);
    private static final int MAX_RETRIES = 5;

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<String, String> kafka,
            @Value("${consumer.first-retry-ms}") long firstRetryMs) {
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(MAX_RETRIES);
        backOff.setInitialInterval(firstRetryMs);
        backOff.setMultiplier(2);

        DefaultErrorHandler handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafka), backOff);
        // Unreadable JSON stays unreadable, so it goes straight to the dead-letter topic.
        handler.addNotRetryableExceptions(JacksonException.class);
        handler.setRetryListeners(this);
        // Spring's own retry messages don't carry the orderId. The two below replace them.
        handler.setLogLevel(KafkaException.Level.DEBUG);
        return handler;
    }

    @Override
    public void failedDelivery(ConsumerRecord<?, ?> record, Exception e, int attempt) {
        log.warn("orderId={} attempt {} failed on {}: {}", record.key(), attempt, record.topic(),
                NestedExceptionUtils.getMostSpecificCause(e).toString());
    }

    @Override
    public void recovered(ConsumerRecord<?, ?> record, Exception e) {
        log.error("orderId={} moved from {} to its dead-letter topic", record.key(), record.topic(), e);
    }
}
