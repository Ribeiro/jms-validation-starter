package io.github.jmsvalidation.model;

import java.time.OffsetDateTime;
import java.util.Map;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Representa uma mensagem encaminhada para a Dead Letter Queue.
 * Serializado como JSON pelo {@code MappingJackson2MessageConverter}.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DlqMessage {

    /** Payload original serializado em JSON (ou {@code "<payload unavailable>"}). */
    private String originalPayload;

    /** Mensagem da exceção que motivou o encaminhamento. */
    private String errorMessage;

    /** Nome simples da classe da exceção (ex.: {@code "IllegalArgumentException"}). */
    private String errorType;

    /** Momento do encaminhamento para a DLQ. */
    private OffsetDateTime timestamp;

    /** Headers JMS originais copiados para facilitar rastreabilidade. */
    private Map<String, Object> originalHeaders;
}
