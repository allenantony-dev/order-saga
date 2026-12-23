package com.ordersaga.payments;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

@IntegrationTest
class WalletApiTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    WalletRepository wallets;

    @Test
    void createsAWalletThatCanBeRead() throws Exception {
        String location = postJson("/wallets", "{\"customerId\": 1, \"balancePaise\": 500000}")
                .andExpect(status().isCreated())
                .andReturn().getResponse().getHeader("Location");

        mvc.perform(get(location))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value(1))
                .andExpect(jsonPath("$.balancePaise").value(500000));
    }

    @Test
    void aSecondWalletForTheSameCustomerIs409AndKeepsTheFirst() throws Exception {
        wallets.create(2, 1000);

        postJson("/wallets", "{\"customerId\": 2, \"balancePaise\": 9999}")
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail").value("Customer 2 already has a wallet"));

        assertThat(wallets.find(2)).contains(new Wallet(2, 1000));
    }

    @Test
    void topUpAddsToTheBalance() throws Exception {
        wallets.create(3, 1000);

        postJson("/wallets/3/topup", "{\"amountPaise\": 250}")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.balancePaise").value(1250));

        assertThat(wallets.find(3)).contains(new Wallet(3, 1250));
    }

    @Test
    void missingWalletIs404() throws Exception {
        mvc.perform(get("/wallets/999"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.detail").value("Customer 999 has no wallet"));

        postJson("/wallets/999/topup", "{\"amountPaise\": 1}").andExpect(status().isNotFound());
    }

    @Test
    void invalidWalletNamesEveryBadField() throws Exception {
        postJson("/wallets", "{\"customerId\": 0, \"balancePaise\": -1}")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.customerId").exists())
                .andExpect(jsonPath("$.errors.balancePaise").exists());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            {}
            {"amountPaise": 0}
            {"amountPaise": -5}
            {"amountPaise": 10.5}
            {"amountPaise": 100000000001}
            """)
    void badTopUpIs400AndLeavesTheBalanceAlone(String body) throws Exception {
        wallets.create(4, 1000);

        postJson("/wallets/4/topup", body).andExpect(status().isBadRequest());

        assertThat(wallets.find(4)).contains(new Wallet(4, 1000));
    }

    private ResultActions postJson(String path, String body) throws Exception {
        return mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(body));
    }
}
