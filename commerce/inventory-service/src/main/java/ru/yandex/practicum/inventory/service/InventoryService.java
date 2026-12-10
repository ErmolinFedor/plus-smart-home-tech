package ru.yandex.practicum.inventory.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.inventory.dto.InventoryDto;
import ru.yandex.practicum.inventory.dto.ReserveRequest;
import ru.yandex.practicum.inventory.dto.ReserveResponse;
import ru.yandex.practicum.inventory.dto.UpdateInventoryRequest;
import ru.yandex.practicum.inventory.entity.Inventory;
import ru.yandex.practicum.inventory.exception.InsufficientStockException;
import ru.yandex.practicum.inventory.exception.NotFoundException;
import ru.yandex.practicum.inventory.repository.InventoryRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class InventoryService {
    private final InventoryRepository inventoryRepository;

    public List<InventoryDto> getAll() {
        return inventoryRepository.findAll().stream()
                .map(this::toDto)
                .toList();
    }

    public InventoryDto getByProductId(Long productId) {
        return toDto(findByProductIdOrThrow(productId));
    }

    @Transactional
    public InventoryDto create(UpdateInventoryRequest request) {
        if (inventoryRepository.existsByProductId(request.productId())) {
            throw new IllegalArgumentException("Складская запись для товара id=" + request.productId() + " уже существует");
        }

        Inventory inventory = Inventory.builder()
                .productId(request.productId())
                .quantity(request.quantity())
                .reservedQuantity(0)
                .build();

        return toDto(inventoryRepository.save(inventory));
    }

    @Transactional
    public InventoryDto update(UpdateInventoryRequest request) {
        Inventory inventory = findByProductIdOrThrow(request.productId());

        if (request.quantity() < inventory.getReservedQuantity()) {
            throw new IllegalArgumentException(
                    "Общее количество (" + request.quantity() + ") не может быть меньше зарезервированного (" + inventory.getReservedQuantity() + ")"
            );
        }

        inventory.setQuantity(request.quantity());
        return toDto(inventoryRepository.save(inventory));
    }

    @Transactional
    public ReserveResponse reserve(ReserveRequest request) {
        Inventory inventory = findByProductIdOrThrow(request.productId());
        int available = inventory.getAvailableQuantity();

        if (available < request.quantity()) {
            throw new InsufficientStockException(
                    "Недостаточно товара id=" + request.productId() + " на складе. Доступно: " + available + ", запрошено: " + request.quantity()
            );
        }

        inventory.setReservedQuantity(inventory.getReservedQuantity() + request.quantity());
        Inventory saved = inventoryRepository.save(inventory);

        return new ReserveResponse(
                true,
                saved.getAvailableQuantity(),
                "Товар успешно зарезервирован"
        );
    }

    @Transactional
    public ReserveResponse release(ReserveRequest request) {
        Inventory inventory = findByProductIdOrThrow(request.productId());
        if (inventory.getReservedQuantity() < request.quantity()) {
            throw new IllegalArgumentException(
                    "Нельзя снять с резерва больше, чем зарезервировано (" + inventory.getReservedQuantity() + ")"
            );
        }

        inventory.setReservedQuantity(inventory.getReservedQuantity() - request.quantity());
        Inventory saved = inventoryRepository.save(inventory);

        return new ReserveResponse(
                true,
                saved.getAvailableQuantity(),
                "Резерв успешно снят"
        );
    }

    private Inventory findByProductIdOrThrow(Long productId) {
        return inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> new NotFoundException("Складская запись для товара id=" + productId + " не найдена"));
    }

    private InventoryDto toDto(Inventory inventory) {
        return new InventoryDto(
                inventory.getId(),
                inventory.getProductId(),
                inventory.getQuantity(),
                inventory.getReservedQuantity(),
                inventory.getAvailableQuantity()
        );
    }
}
