package ru.yandex.practicum.order.client.dto;

public record InventoryReserveRequest(Long productId, Integer quantity) {
}
