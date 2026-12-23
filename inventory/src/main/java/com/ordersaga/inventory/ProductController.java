package com.ordersaga.inventory;

import java.net.URI;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class ProductController {

    // 1 crore rupees. Any int quantity times this still fits in a long.
    private static final long MAX_PRICE_PAISE = 1_000_000_000L;

    private final ProductRepository products;

    public ProductController(ProductRepository products) {
        this.products = products;
    }

    public record CreateProductRequest(
            @NotBlank @Size(max = 200) String name,
            @NotNull @Positive @Max(MAX_PRICE_PAISE) Long pricePaise,
            @NotNull @PositiveOrZero Integer stock) {
    }

    public record RestockRequest(@NotNull @Positive Integer quantity) {
    }

    @PostMapping("/products")
    public ResponseEntity<Product> create(@Valid @RequestBody CreateProductRequest request) {
        Product product = products.create(request.name(), request.pricePaise(), request.stock());
        return ResponseEntity.created(URI.create("/inventory/" + product.productId())).body(product);
    }

    @GetMapping("/inventory/{productId}")
    public Product get(@PathVariable long productId) {
        return products.find(productId).orElseThrow(() -> notFound(productId));
    }

    @PostMapping("/inventory/{productId}/restock")
    public Product restock(@PathVariable long productId, @Valid @RequestBody RestockRequest request) {
        return products.restock(productId, request.quantity()).orElseThrow(() -> notFound(productId));
    }

    private static ResponseStatusException notFound(long productId) {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "Product " + productId + " does not exist");
    }
}
