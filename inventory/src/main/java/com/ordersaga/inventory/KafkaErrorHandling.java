package com.ordersaga.inventory;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.core.JacksonException;

/**
 * Retries a failed event with growing pauses. If the database is unavailable the event is fine, so it
 * is retried until the database returns. Any other error moves it to "&lt;topic&gt;-dlt" after the last
 * retry. Later events on the same partition wait meanwhile, which keeps each order's events in sequence.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaErrorHandling implements RetryListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandling.class);
    private static final int MAX_RETRIES = 5;

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<String, String> kafka,
            @Value("${consumer.first-retry-ms}") long firstRetryMs,
            @Value("${consumer.max-outage-retry-ms}") long maxOutageRetryMs) {
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(MAX_RETRIES);
        backOff.setInitialInterval(firstRetryMs);
        backOff.setMultiplier(2);

        ExponentialBackOff outageBackOff = new ExponentialBackOff(firstRetryMs, 2);
        outageBackOff.setMaxInterval(maxOutageRetryMs);

        DefaultErrorHandler handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafka), backOff);
        // Null means the default above.
        handler.setBackOffFunction((record, e) -> isDatabaseOutage(e) ? outageBackOff : null);
        // Unreadable JSON stays unreadable, so it goes straight to the dead-letter topic.
        handler.addNotRetryableExceptions(JacksonException.class);
        handler.setRetryListeners(this);
        // Spring's own retry messages don't carry the orderId. The two below replace them.
        handler.setLogLevel(KafkaException.Level.DEBUG);
        return handler;
    }

    /** No connection, a lost connection, or a temporary error such as a timeout or deadlock. */
    private static boolean isDatabaseOutage(Exception e) {
        return e instanceof CannotCreateTransactionException
                || e instanceof DataAccessResourceFailureException
                || e instanceof TransientDataAccessException;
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
