package com.andres.course.springcloud.kafka.api.services;

import com.andres.course.springcloud.kafka.api.messaging.ReplyInbox;
import com.andres.course.springcloud.kafka.api.models.Command;
import com.andres.course.springcloud.kafka.api.models.Reply;
import com.andres.course.springcloud.kafka.api.models.dto.ProductDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class ProductCommandServiceImpl implements ProductCommandService {
    private final StreamBridge bridge;
    private final ReplyInbox replyInbox;
    private static final Logger logger = LoggerFactory.getLogger(ProductCommandServiceImpl.class);
    public ProductCommandServiceImpl(StreamBridge bridge,  ReplyInbox replyInbox) {
        this.bridge = bridge;
        this.replyInbox = replyInbox;
    }

    @Override
    public Reply<?> sendCreateAndAwait(ProductDto dto, Duration timeout) {

        Command<ProductDto> cmd = new Command<>("CREATE", null, dto);
        return sendAndAwait(cmd, timeout);
    }

    @Override
    public Reply<?> sendReadAndAwait(Long id, Duration timeout) {
        Command<ProductDto> cmd = new Command<>("READ", id, null);
        return sendAndAwait(cmd, timeout);
    }

    @Override
    public Reply<?> sendReadAllAndAwait(Duration timeout) {
        Command<Object> cmd = new Command<>("READ_ALL", null, null);
        return sendAndAwait(cmd, timeout);
    }

    @Override
    public Reply<?> sendUpdateAndAwait(ProductDto dto, Long id, Duration timeout) {
        Command<ProductDto> cmd = new Command<>("UPDATE", id, dto);
        return sendAndAwait(cmd, timeout);
    }

    @Override
    public Reply<?> sendDeleteAndAwait(Long id, Duration timeout) {
        Command<Object> cmd = new Command<>("DELETE", id, null);
        return sendAndAwait(cmd, timeout);
    }

    private Reply<?> sendAndAwait(Command<?> cmd, Duration timeout) {
        String correlationId = UUID.randomUUID().toString();
        logger.info("Api Products Client Creating product with correlationId {}", correlationId);

        var future = replyInbox.register(correlationId);

        var msg = MessageBuilder.withPayload(cmd)
                .setHeader("correlationId", correlationId).build();

        boolean sent = this.bridge.send("commands-out-0", msg);

        if(!sent){
            throw new IllegalStateException("No se pudo enviar el comando a kafka.");
        }

        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new RuntimeException("Timeout esperando respuesta de products-commands desde Kafka", e);
        }
    }
}
