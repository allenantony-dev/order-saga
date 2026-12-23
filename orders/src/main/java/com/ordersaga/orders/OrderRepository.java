package com.ordersaga.orders;

import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class OrderRepository {

    private final JdbcClient jdbc;

    public OrderRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Returns empty if the idempotency key is already taken. If another request is inserting the
     * same key right now, this waits for it to commit, so the order it created can then be read.
     */
    public Optional<Order> create(UUID orderId, String idempotencyKey, long customerId, long productId,
            int quantity) {
        return jdbc.sql("""
                        INSERT INTO orders (id, idempotency_key, customer_id, product_id, quantity)
                        VALUES (:id, :idempotencyKey, :customerId, :productId, :quantity)
                        ON CONFLICT (idempotency_key) DO NOTHING
                        RETURNING id AS order_id, customer_id, product_id, quantity, status
                        """)
                .param("id", orderId)
                .param("idempotencyKey", idempotencyKey)
                .param("customerId", customerId)
                .param("productId", productId)
                .param("quantity", quantity)
                .query(Order.class)
                .optional();
    }

    public Optional<Order> find(UUID orderId) {
        return jdbc.sql("""
                        SELECT id AS order_id, customer_id, product_id, quantity, status
                        FROM orders WHERE id = :id
                        """)
                .param("id", orderId)
                .query(Order.class)
                .optional();
    }

    public Optional<Order> findByIdempotencyKey(String idempotencyKey) {
        return jdbc.sql("""
                        SELECT id AS order_id, customer_id, product_id, quantity, status
                        FROM orders WHERE idempotency_key = :idempotencyKey
                        """)
                .param("idempotencyKey", idempotencyKey)
                .query(Order.class)
                .optional();
    }
}
