package com.andres.course.springcloud.kafka.api.controllers;

import com.andres.course.springcloud.kafka.api.models.Reply;
import com.andres.course.springcloud.kafka.api.models.dto.ProductDto;
import com.andres.course.springcloud.kafka.api.services.ProductCommandService;
import jakarta.validation.Valid;
import org.jspecify.annotations.NonNull;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Duration;
import java.util.Map;

@RestController
@RequestMapping("/products")
public class ProductController {
    private final ProductCommandService commandService;
    public ProductController(ProductCommandService commandService) {
        this.commandService = commandService;
    }

    @PostMapping
    public ResponseEntity<?> create(@Valid @RequestBody ProductDto dto) {
        Reply<?> reply = commandService.sendCreateAndAwait(dto, Duration.ofSeconds(5));
        return getResponseEntity(reply);
    }

    @GetMapping("/{id}")
    public ResponseEntity<?> getById(@PathVariable Long id) {
        Reply<?> reply = commandService.sendReadAndAwait(id, Duration.ofSeconds(5));
        return getResponseEntity(reply);
    }

    @GetMapping
    public ResponseEntity<?> getAll(){
        Reply<?> reply = commandService.sendReadAllAndAwait(Duration.ofSeconds(5));
        return getResponseEntity(reply);
    }

    @PutMapping("/{id}")
    public ResponseEntity<?> update(@PathVariable Long id, @Valid @RequestBody ProductDto dto) {
        Reply<?> reply = commandService.sendUpdateAndAwait(dto, id, Duration.ofSeconds(5));
        return getResponseEntity(reply);
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<?> delete(@PathVariable Long id) {
        Reply<?> reply = commandService.sendDeleteAndAwait(id, Duration.ofSeconds(5));
        return getResponseEntity(reply);
    }
    private static @NonNull ResponseEntity<?> getResponseEntity(Reply<?> reply) {
        if("SUCCESS".equalsIgnoreCase(reply.status())){
            return ResponseEntity.ok(reply.body());
        }
        return ResponseEntity.badRequest().body(Map.of("error", reply.message()));
    }
}
