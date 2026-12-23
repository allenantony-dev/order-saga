package com.ordersaga.inventory;

public record Product(long productId, String name, long pricePaise, long stock) {
}
