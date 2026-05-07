package com.andres.course.springcloud.kafka.command.handlers;

import com.andres.course.springcloud.kafka.command.models.Command;
import com.andres.course.springcloud.kafka.command.models.Reply;
import com.andres.course.springcloud.kafka.command.models.dto.ProductDto;
import com.andres.course.springcloud.kafka.command.services.ProductService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;

import java.util.function.Consumer;
import java.util.function.Function;

@Configuration
public class ProductCommandConsumer {
    private static final Logger log = LoggerFactory.getLogger(ProductCommandConsumer.class);

    private final ProductService service;

    public ProductCommandConsumer(ProductService productService) {
        this.service = productService;
    }

    @Bean
    public Function<Message<Command<ProductDto>>, Message<Reply<?>>> handleCommands() {
        return msg -> {
            Command<ProductDto> cmd = msg.getPayload();
            String type = cmd.type() == null ? "" : cmd.type().toUpperCase();
            Reply<?> reply;
            switch (type) {
                case "CREATE" -> {
                    if(cmd.body() == null) {
                        log.warn("Create Empty body");
                        reply = new Reply<>("ERROR", "Create Empty body", null);
                    }
                    ProductDto productSave = service.create(cmd.body());

                    log.info("Creating product name={}, price={}", productSave.name(), productSave.price());
                    reply = new Reply<>("SUCCESS", "Create product name", productSave);
                }
                case "READ" -> {
                    if(cmd.id() == null) {
                        log.warn("Id is required");
                        reply = new Reply<>("ERROR", "Id is required", null);
                    }
                    ProductDto dto = service.findById(cmd.id());
                    reply = (dto == null)?
                            new Reply<>("ERROR", "Product not found", null):
                            new Reply<>("SUCCESS", "Read product name", dto);
                    log.info("Reading product by id");
                }
                case "READ_ALL" -> {
                    reply = new Reply<>("SUCCESS", "Read all products", service.findAll());
                    log.info("Reading all products");
                }
                case "UPDATE" -> {
                    if(cmd.body() == null || cmd.id() == null) {
                        log.warn("Id and body is required");
                        reply = new Reply<>("ERROR", "Id and body is required", null);
                    }
                    ProductDto dto = service.findById(cmd.id());

                    if(dto != null) {
                        reply = new Reply<>("SUCCESS", "Update product name", dto);
                        log.info("Updating product name={}, price={}", dto.name(), dto.price());
                    } else  {
                        reply = new Reply<>("ERROR", "Product not found", null);
                        log.info("Product not found, null dto");
                    }
                }
                case "DELETE" -> {
                    if(cmd.id() == null) {
                        log.warn("Id is required");
                        reply = new Reply<>("ERROR", "Id is required", null);
                    }
                    boolean result = service.delete(cmd.id());
                    reply = (result)? new Reply<>("SUCCESS", "Deleting Product", "deleted"):
                            new Reply<>("ERROR", "Product not found", null);

                    log.info("Deleting product");
                }
                default -> {
                    log.warn("Unknown command type={}", type);
                    reply = new Reply<>("ERROR", "Unknown command type", null);
                }
            }
            String correlationId = msg.getHeaders().get("correlationId", String.class);
            log.info("Recibiendo CorrelationId={}", correlationId);

            MessageBuilder<Reply<?>> out = MessageBuilder.withPayload(reply);
            if(correlationId != null) {
                out.setHeader("correlationId", correlationId);
            }
            
            return out.build();
        };
    }
}
