package com.ordersaga.inventory;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class ReservationRepository {

    private final JdbcClient jdbc;

    public ReservationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void create(UUID orderId, long productId, int quantity) {
        jdbc.sql("INSERT INTO reservations (order_id, product_id, quantity) VALUES (:orderId, :productId, :quantity)")
                .param("orderId", orderId)
                .param("productId", productId)
                .param("quantity", quantity)
                .update();
    }

    /**
     * Gives the stock back and returns true, or returns false if the order holds none. The status
     * check and both writes are one statement, so the same stock cannot be returned twice.
     */
    public boolean release(UUID orderId) {
        return jdbc.sql("""
                        WITH released AS (
                            UPDATE reservations SET status = 'RELEASED'
                            WHERE order_id = :orderId AND status = 'RESERVED'
                            RETURNING product_id, quantity
                        )
                        UPDATE products SET stock = stock + released.quantity
                        FROM released WHERE products.id = released.product_id
                        """)
                .param("orderId", orderId)
                .update() == 1;
    }
}
