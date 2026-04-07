package io.github.jmsvalidation.exception;

import java.util.Map;

/**
 * Sinaliza ao container JMS que a mensagem não deve ser reenviada após falha.
 *
 * <p>Quando o projeto consumidor configura o {@code JmsListenerContainerFactory}
 * com um {@code ErrorHandler} que distingue tipos de exceção, lançar
 * {@code NonRetryableProcessingException} em vez de {@link MessageProcessingException}
 * evita redelivery desnecessário para erros permanentes (ex.: falha de validação
 * de negócio, schema incompatível).
 */
public class NonRetryableProcessingException extends MessageProcessingException {

    private static final long serialVersionUID = 1L;

    public NonRetryableProcessingException(String message,
                                           String messageId,
                                           Map<String, Object> headers,
                                           Reason reason,
                                           Throwable cause) {
        super(message, messageId, headers, reason, cause);
    }
}
