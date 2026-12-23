package com.ordersaga.inventory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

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

@SpringBootTest
@AutoConfigureMockMvc
@Import(PostgresConfig.class)
class ProductApiTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    ProductRepository products;

    @Test
    void createsAProductThatCanBeRead() throws Exception {
        String location = postJson("/products", """
                {"name": "Keyboard", "pricePaise": 249900, "stock": 10}""")
                .andExpect(status().isCreated())
                .andReturn().getResponse().getHeader("Location");

        mvc.perform(get(location))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("Keyboard"))
                .andExpect(jsonPath("$.pricePaise").value(249900))
                .andExpect(jsonPath("$.stock").value(10));
    }

    @Test
    void restockAddsToTheExistingStock() throws Exception {
        long id = products.create("Mouse", 99900, 5).productId();

        postJson("/inventory/" + id + "/restock", "{\"quantity\": 7}")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.stock").value(12));

        assertThat(products.find(id).orElseThrow().stock()).isEqualTo(12);
    }

    @Test
    void unknownProductIs404() throws Exception {
        mvc.perform(get("/inventory/999999"))
                .andExpect(status().isNotFound())
                .andExpect(header().string("Content-Type", MediaType.APPLICATION_PROBLEM_JSON_VALUE))
                .andExpect(jsonPath("$.detail").value("Product 999999 does not exist"));

        postJson("/inventory/999999/restock", "{\"quantity\": 1}").andExpect(status().isNotFound());
    }

    @Test
    void invalidProductNamesEveryBadField() throws Exception {
        postJson("/products", "{\"name\": \" \", \"pricePaise\": 0, \"stock\": -1}")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.name").exists())
                .andExpect(jsonPath("$.errors.pricePaise").exists())
                .andExpect(jsonPath("$.errors.stock").exists());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            {}
            {"name": "Pen", "stock": 1}
            {"name": "Pen", "pricePaise": 10.5, "stock": 1}
            {"name": "Pen", "pricePaise": 1000000001, "stock": 1}
            not json
            """)
    void badProductIs400(String body) throws Exception {
        postJson("/products", body)
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").exists());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            {}
            {"quantity": 0}
            {"quantity": -5}
            {"quantity": 1.5}
            """)
    void badRestockIs400AndLeavesStockAlone(String body) throws Exception {
        long id = products.create("Lamp", 50000, 3).productId();

        postJson("/inventory/" + id + "/restock", body).andExpect(status().isBadRequest());

        assertThat(products.find(id).orElseThrow().stock()).isEqualTo(3);
    }

    private ResultActions postJson(String path, String body) throws Exception {
        return mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(body));
    }
}
