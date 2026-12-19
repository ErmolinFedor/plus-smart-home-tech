package ru.yandex.practicum.order.client;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import ru.yandex.practicum.order.client.dto.InventoryReserveRequest;
import ru.yandex.practicum.order.client.dto.InventoryReserveResponse;

@FeignClient(name = "inventory-service", path = "/api/inventory", fallback = InventoryClientFallback.class)
public interface InventoryClient {
    @PostMapping("/reserve")
    InventoryReserveResponse reserve(@RequestBody InventoryReserveRequest request);

    @PostMapping("/release")
    InventoryReserveResponse release(@RequestBody InventoryReserveRequest request);
}
