package com.ordersaga.inventory;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@SpringBootTest
@Import(PostgresConfig.class)
class ReserveStockTest {

    @Autowired
    ProductRepository products;

    @Test
    void twentyConcurrentReservationsForTenItemsReserveExactlyTen() throws Exception {
        long id = products.create("Console", 4999900, 10).productId();

        int succeeded = 0;
        try (ExecutorService buyers = Executors.newFixedThreadPool(20)) {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Boolean>> attempts = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                attempts.add(buyers.submit(() -> {
                    start.await();
                    return products.reserve(id, 1).isPresent();
                }));
            }
            start.countDown();
            for (Future<Boolean> attempt : attempts) {
                if (attempt.get()) {
                    succeeded++;
                }
            }
        }

        assertThat(succeeded).isEqualTo(10);
        assertThat(stockOf(id)).isZero();
    }

    @Test
    void reservingReturnsTheTotalPrice() {
        long id = products.create("Cable", 19900, 5).productId();

        assertThat(products.reserve(id, 3)).contains(59700L);
        assertThat(stockOf(id)).isEqualTo(2);
    }

    @Test
    void reservingMoreThanTheStockTakesNothing() {
        long id = products.create("Desk", 899900, 2).productId();

        assertThat(products.reserve(id, 3)).isEmpty();
        assertThat(stockOf(id)).isEqualTo(2);
    }

    @Test
    void reservingAnUnknownProductFails() {
        assertThat(products.reserve(999999, 1)).isEmpty();
    }

    private long stockOf(long id) {
        return products.find(id).orElseThrow().stock();
    }
}
