package com.ordersaga.payments;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** Both writes must share the transaction of the charge, so a payment is never recorded without it. */
@Repository
@Transactional(propagation = Propagation.MANDATORY)
public class PaymentRepository {

    private final JdbcClient jdbc;

    public PaymentRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Records a COMPLETED payment and returns true, or returns false if the order already has a
     * payment. Call it before charging, and call fail if the charge is refused.
     */
    public boolean create(UUID orderId, long customerId, long amountPaise) {
        return jdbc.sql("""
                        INSERT INTO payments (order_id, customer_id, amount_paise, status)
                        VALUES (:orderId, :customerId, :amountPaise, 'COMPLETED')
                        ON CONFLICT (order_id) DO NOTHING
                        """)
                .param("orderId", orderId)
                .param("customerId", customerId)
                .param("amountPaise", amountPaise)
                .update() == 1;
    }

    public void fail(UUID orderId, String reason) {
        jdbc.sql("UPDATE payments SET status = 'FAILED', reason = :reason WHERE order_id = :orderId")
                .param("orderId", orderId)
                .param("reason", reason)
                .update();
    }
}
