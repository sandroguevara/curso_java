package com.andres.course.springcloud.kafka.command.services;

import com.andres.course.springcloud.kafka.command.entities.Product;
import com.andres.course.springcloud.kafka.command.models.dto.ProductDto;
import com.andres.course.springcloud.kafka.command.models.mapper.Mappers;
import com.andres.course.springcloud.kafka.command.repositories.ProductRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class ProductServiceImpl implements ProductService {

    private final ProductRepository productRepository;

    public ProductServiceImpl(ProductRepository productRepository) {
        this.productRepository = productRepository;
    }

    @Override
    @Transactional
    public ProductDto create(ProductDto dto) {
        return Mappers.toDto(productRepository.save(Mappers.toEntity(dto)));
    }

    @Override
    @Transactional
    public ProductDto update(Long id, ProductDto dto) {
        Product entity = productRepository.findById(id).orElse(null);
        if (entity == null) {
            return null;
        }
        entity.setName(dto.name());
        entity.setPrice(dto.price());
        return Mappers.toDto(productRepository.save(entity));
    }

    @Override
    @Transactional
    public boolean delete(Long id) {
        boolean result = productRepository.existsById(id);
        if (result) {
            productRepository.deleteById(id);
            return true;
        }
        return false;
    }

    @Override
    @Transactional(readOnly = true)
    public ProductDto findById(Long id) {
        return productRepository.findById(id).map(Mappers::toDto).orElse(null);
    }

    @Override
    @Transactional(readOnly = true)
    public List<ProductDto> findAll() {
        return productRepository.findAll()
                .stream()
                .map(Mappers::toDto)
                .toList();
    }
}
