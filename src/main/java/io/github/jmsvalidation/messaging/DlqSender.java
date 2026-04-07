package io.github.jmsvalidation.messaging;

import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Objects;

import org.springframework.jms.core.JmsTemplate;
import org.springframework.lang.NonNull;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Recover;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.jmsvalidation.exception.MessageProcessingException;
import io.github.jmsvalidation.model.DlqMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Encaminha mensagens poison para a Dead Letter Queue com retry exponencial.
 *
 * <p>Extraído como {@code @Component} dedicado para que {@link Retryable} e
 * {@link Recover} funcionem via proxy AOP do Spring Retry. Métodos anotados
 * com {@code @Retryable} precisam ser {@code public} e chamados externamente
 * ao bean — chamadas via {@code this.} bypassam o proxy silenciosamente.
 *
 * <h3>Política de retry</h3>
 * <ul>
 *   <li>4 tentativas (1 original + 3 retries)</li>
 *   <li>Backoff exponencial: 1 s → 2 s → 4 s → 8 s (máx. 10 s) com jitter</li>
 *   <li>Após esgotar as tentativas, {@link #recoverDlqSend} lança
 *       {@link MessageProcessingException} com {@code Reason.DLQ_FAILURE},
 *       acionando rollback da sessão JMS.</li>
 * </ul>
 *
 * <h3>Customização da política de retry</h3>
 * <p>Para sobrescrever os valores padrão de retry no projeto consumidor, declare
 * um bean {@code DlqSender} próprio — o auto-configure usa
 * {@code @ConditionalOnMissingBean} e não registrará o bean da biblioteca.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DlqSender {

    private final JmsTemplate jmsTemplate;
    private final ObjectMapper objectMapper;

    /**
     * Serializa o payload em um {@link DlqMessage} e envia para a DLQ.
     * Método {@code public} para que o proxy AOP intercepte as retentativas.
     *
     * @param payload        objeto do listener (pode ser {@code null})
     * @param headers        headers JMS originais
     * @param dlqDestination nome da fila DLQ já resolvido
     * @param originalError  exceção que originou o encaminhamento
     * @param messageId      identificador para rastreabilidade
     */
    @Retryable(
            maxAttempts = 4,
            backoff = @Backoff(delay = 1000, maxDelay = 10000, multiplier = 2.0, random = true),
            retryFor = Exception.class
    )
    public void send(Object payload,
                     Map<String, Object> headers,
                     @NonNull String dlqDestination,
                     Exception originalError,
                     String messageId) {

        log.debug("Sending message [{}] to DLQ [{}]", messageId, dlqDestination);

        String payloadJson = serializePayload(payload, messageId, headers);

        DlqMessage dlqMessage = DlqMessage.builder()
                .originalPayload(payloadJson)
                .errorMessage(originalError.getMessage())
                .errorType(originalError.getClass().getSimpleName())
                .timestamp(OffsetDateTime.now())
                .originalHeaders(headers)
                .build();

        // dlqMessage is constructed locally and is guaranteed non-null.
        jmsTemplate.convertAndSend(dlqDestination, Objects.requireNonNull(dlqMessage));

        log.warn("Message [{}] forwarded to DLQ [{}]. Reason: {}",
                messageId, dlqDestination, originalError.getClass().getSimpleName());
    }

    /**
     * Acionado pelo Spring Retry após esgotar todas as tentativas de {@link #send}.
     * Lança {@link MessageProcessingException} com {@code Reason.DLQ_FAILURE}
     * para que o container JMS faça rollback e reentregue a mensagem original.
     */
    @Recover
    public void recoverDlqSend(Exception ex,
                               Object payload,
                               Map<String, Object> headers,
                               String dlqDestination,
                               Exception originalError,
                               String messageId) {

        log.error("CRITICAL: all DLQ send attempts failed for message [{}] to [{}].",
                messageId, dlqDestination, ex);

        throw new MessageProcessingException(
                "Failed to send message to DLQ after all retries: " + dlqDestination,
                messageId,
                headers,
                MessageProcessingException.Reason.DLQ_FAILURE,
                ex);
    }

    // -------------------------------------------------------------------------

    private String serializePayload(Object payload, String messageId, Map<String, Object> headers) {
        if (payload == null) {
            return "<payload unavailable>";
        }
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException jpe) {
            log.error("Failed to serialize payload for DLQ. MessageId=[{}]", messageId, jpe);
            throw new MessageProcessingException(
                    "Failed to serialize DLQ message payload",
                    messageId,
                    headers,
                    MessageProcessingException.Reason.SERIALIZATION,
                    jpe);
        }
    }
}
