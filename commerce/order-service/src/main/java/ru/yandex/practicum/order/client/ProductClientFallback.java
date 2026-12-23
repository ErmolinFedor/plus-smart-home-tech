package ru.yandex.practicum.order.client;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.order.client.dto.ProductResponse;

@Slf4j
@Component
public class ProductClientFallback implements ProductClient {
    @Override
    public ProductResponse getProductById(Long id) {
        log.warn("Сработал fallback для product-service при запросе товара id={}", id);
        throw new IllegalStateException("Сервис каталога временно недоступен. Повторите попытку позже.");
    }
}
