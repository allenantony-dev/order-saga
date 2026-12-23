package com.ordersaga.payments;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

@IntegrationTest
class ChargeWalletTest {

    @Autowired
    WalletRepository wallets;

    @Test
    void concurrentChargesNeverSpendMoreThanTheBalance() throws Exception {
        wallets.create(100, 1000);

        int succeeded = 0;
        try (ExecutorService orders = Executors.newFixedThreadPool(20)) {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Boolean>> charges = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                charges.add(orders.submit(() -> {
                    start.await();
                    return wallets.charge(100, 100);
                }));
            }
            start.countDown();
            for (Future<Boolean> charge : charges) {
                if (charge.get()) {
                    succeeded++;
                }
            }
        }

        assertThat(succeeded).isEqualTo(10);
        assertThat(wallets.find(100)).contains(new Wallet(100, 0));
    }
}
