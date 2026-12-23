package com.ordersaga.inventory;

import java.util.Optional;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class ProductRepository {

    private final JdbcClient jdbc;

    public ProductRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Product create(String name, long pricePaise, long stock) {
        return jdbc.sql("""
                        INSERT INTO products (name, price_paise, stock)
                        VALUES (:name, :pricePaise, :stock)
                        RETURNING id AS product_id, name, price_paise, stock
                        """)
                .param("name", name)
                .param("pricePaise", pricePaise)
                .param("stock", stock)
                .query(Product.class)
                .single();
    }

    public Optional<Product> find(long productId) {
        return jdbc.sql("SELECT id AS product_id, name, price_paise, stock FROM products WHERE id = :id")
                .param("id", productId)
                .query(Product.class)
                .optional();
    }

    public Optional<Product> restock(long productId, int quantity) {
        return jdbc.sql("""
                        UPDATE products SET stock = stock + :quantity
                        WHERE id = :id
                        RETURNING id AS product_id, name, price_paise, stock
                        """)
                .param("id", productId)
                .param("quantity", quantity)
                .query(Product.class)
                .optional();
    }

    /**
     * Takes the stock and returns the total price, or empty if there is not enough. The stock check
     * and the write are one statement, so concurrent reservations cannot act on the same stock.
     */
    public Optional<Long> reserve(long productId, int quantity) {
        return jdbc.sql("""
                        UPDATE products SET stock = stock - :quantity
                        WHERE id = :id AND stock >= :quantity
                        RETURNING price_paise * :quantity
                        """)
                .param("id", productId)
                .param("quantity", quantity)
                .query(Long.class)
                .optional();
    }
}
