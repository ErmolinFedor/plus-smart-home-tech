package ru.yandex.practicum.order.client;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.order.client.dto.InventoryReserveRequest;
import ru.yandex.practicum.order.client.dto.InventoryReserveResponse;

@Slf4j
@Component
public class InventoryClientFallback implements InventoryClient {
    @Override
    public InventoryReserveResponse reserve(InventoryReserveRequest request) {
        log.warn("Сработал fallback при резервировании товара id={}", request.productId());
        throw new IllegalStateException("Складской сервис временно недоступен. Повторите попытку позже.");
    }

    @Override
    public InventoryReserveResponse release(InventoryReserveRequest request) {
        log.warn("Сработал fallback при снятии резерва для товара id={}", request.productId());
        return new InventoryReserveResponse(false, 0, "Fallback: не удалось снять резерв");
    }
}
