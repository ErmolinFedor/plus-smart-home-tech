package ru.yandex.practicum.order.client.dto;

public record InventoryReserveResponse(boolean success, Integer availableQuantity, String message) {
}
