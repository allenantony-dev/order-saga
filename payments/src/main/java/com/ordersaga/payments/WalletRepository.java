package com.ordersaga.payments;

import java.util.Optional;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class WalletRepository {

    private final JdbcClient jdbc;

    public WalletRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns empty if the customer already has a wallet. */
    public Optional<Wallet> create(long customerId, long balancePaise) {
        return jdbc.sql("""
                        INSERT INTO wallets (customer_id, balance_paise)
                        VALUES (:customerId, :balancePaise)
                        ON CONFLICT (customer_id) DO NOTHING
                        RETURNING customer_id, balance_paise
                        """)
                .param("customerId", customerId)
                .param("balancePaise", balancePaise)
                .query(Wallet.class)
                .optional();
    }

    public Optional<Wallet> find(long customerId) {
        return jdbc.sql("SELECT customer_id, balance_paise FROM wallets WHERE customer_id = :customerId")
                .param("customerId", customerId)
                .query(Wallet.class)
                .optional();
    }

    public Optional<Wallet> topUp(long customerId, long amountPaise) {
        return jdbc.sql("""
                        UPDATE wallets SET balance_paise = balance_paise + :amountPaise
                        WHERE customer_id = :customerId
                        RETURNING customer_id, balance_paise
                        """)
                .param("customerId", customerId)
                .param("amountPaise", amountPaise)
                .query(Wallet.class)
                .optional();
    }
}
