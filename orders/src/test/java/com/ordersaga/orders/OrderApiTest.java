package com.ordersaga.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@SpringBootTest
@AutoConfigureMockMvc
@Import(PostgresConfig.class)
class OrderApiTest {

    private static final String BODY = "{\"customerId\": 1, \"productId\": 2, \"quantity\": 3}";

    @Autowired
    MockMvc mvc;

    @Test
    void placesAPendingOrderThatCanBeRead() throws Exception {
        String location = place(null, BODY)
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andReturn().getResponse().getHeader("Location");

        mvc.perform(get(location))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value(1))
                .andExpect(jsonPath("$.productId").value(2))
                .andExpect(jsonPath("$.quantity").value(3))
                .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @Test
    void retryWithTheSameKeyReturnsTheOriginalOrder() throws Exception {
        String key = UUID.randomUUID().toString();

        assertThat(placedOrder(key)).isEqualTo(placedOrder(key));
    }

    @Test
    void concurrentRequestsWithTheSameKeyCreateOneOrder() throws Exception {
        String key = UUID.randomUUID().toString();

        Set<String> locations = new HashSet<>();
        try (ExecutorService clients = Executors.newFixedThreadPool(10)) {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<String>> requests = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                requests.add(clients.submit(() -> {
                    start.await();
                    return placedOrder(key);
                }));
            }
            start.countDown();
            for (Future<String> request : requests) {
                locations.add(request.get());
            }
        }

        assertThat(locations).hasSize(1);
    }

    @Test
    void ordersWithoutAKeyAreAlwaysNew() throws Exception {
        assertThat(placedOrder(null)).isNotEqualTo(placedOrder(null));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            {"customerId": 9, "productId": 2, "quantity": 3}
            {"customerId": 1, "productId": 9, "quantity": 3}
            {"customerId": 1, "productId": 2, "quantity": 9}
            """)
    void reusingAKeyForADifferentOrderIs422(String otherBody) throws Exception {
        String key = UUID.randomUUID().toString();
        place(key, BODY).andExpect(status().isAccepted());

        place(key, otherBody)
                .andExpect(status().isUnprocessableContent())
                .andExpect(jsonPath("$.detail").value("This Idempotency-Key was already used for a different order"));
    }

    @Test
    void blankOrOverlongKeyIs400() throws Exception {
        place(" ", BODY).andExpect(status().isBadRequest());
        place("k".repeat(256), BODY).andExpect(status().isBadRequest());
    }

    @Test
    void invalidOrderNamesEveryBadField() throws Exception {
        place(null, "{\"customerId\": 0, \"quantity\": -1}")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.customerId").exists())
                .andExpect(jsonPath("$.errors.productId").exists())
                .andExpect(jsonPath("$.errors.quantity").exists());

        place(null, "{\"customerId\": 1, \"productId\": 2, \"quantity\": 1.5}").andExpect(status().isBadRequest());
    }

    @Test
    void unknownOrderIs404AndMalformedIdIs400() throws Exception {
        UUID unknown = UUID.randomUUID();
        mvc.perform(get("/orders/" + unknown))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.detail").value("Order " + unknown + " does not exist"));

        mvc.perform(get("/orders/abc")).andExpect(status().isBadRequest());
    }

    private String placedOrder(String key) throws Exception {
        return place(key, BODY)
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getHeader("Location");
    }

    private ResultActions place(String key, String body) throws Exception {
        MockHttpServletRequestBuilder request =
                post("/orders").contentType(MediaType.APPLICATION_JSON).content(body);
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        return mvc.perform(request);
    }
}
