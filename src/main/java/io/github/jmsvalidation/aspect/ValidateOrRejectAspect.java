package io.github.jmsvalidation.aspect;

import java.util.Map;
import java.util.Objects;

import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import io.github.jmsvalidation.annotation.ValidateOrReject;
import io.github.jmsvalidation.messaging.DlqSender;
import jakarta.jms.Message;
import jakarta.jms.Session;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Intercepta métodos anotados com {@link ValidateOrReject}, valida o tipo do
 * payload e, em caso de falha, delega o encaminhamento para DLQ ao
 * {@link DlqSender}.
 *
 * <p>O retry com backoff exponencial e o recover de falha total estão em
 * {@link DlqSender} — um {@code @Component} dedicado, onde o proxy AOP do
 * Spring Retry pode interceptar as chamadas corretamente. Métodos privados ou
 * chamados via {@code this.} bypassam o proxy e ignoram {@code @Retryable}
 * silenciosamente; por isso a lógica de retry foi extraída para um bean externo.
 *
 * <h3>Extração do messageId</h3>
 * <p>O header usado para identificar a mensagem nos logs é configurável via
 * {@link ValidateOrReject#messageIdHeader()} (padrão: {@code "JMSMessageID"}).
 * Isso elimina qualquer acoplamento da biblioteca a tipos de domínio do projeto
 * consumidor.
 */
@Aspect
@Component
@Slf4j
@RequiredArgsConstructor
public class ValidateOrRejectAspect {

    private final DlqSender dlqSender;
    private final Environment env;

    @Around("@annotation(validateOrReject)")
    public Object interceptJmsListener(ProceedingJoinPoint joinPoint,
                                       ValidateOrReject validateOrReject) throws Throwable {

        Object[] args = joinPoint.getArgs();
        Object payload = null;
        Map<String, Object> headers = null;

        for (Object arg : args) {
            if (arg instanceof Map<?, ?> map) {
                @SuppressWarnings("unchecked")
                Map<String, Object> h = (Map<String, Object>) map;
                headers = h;
            } else if (arg instanceof Message || arg instanceof Session) {
                // JMS internals — ignored
            } else if (payload == null) {
                payload = arg;
            }
        }

        String messageId = extractMessageId(headers, validateOrReject.messageIdHeader());

        // Validação de tipo: só intercepta IllegalArgumentException de validatePayload.
        // Exceções lançadas por joinPoint.proceed() (listener) propagam normalmente —
        // são responsabilidade do container JMS, não desta camada de validação.
        try {
            validatePayload(payload, validateOrReject.expectedType());
        } catch (IllegalArgumentException validationEx) {
            log.error("Validation failed for message [{}]. Sending to DLQ.", messageId, validationEx);

            String dlq = resolve(validateOrReject.dlqDestination());

            if (!StringUtils.hasText(dlq) || looksUnresolved(dlq)) {
                log.warn("DLQ destination not set or unresolved: '{}'. "
                        + "Message will be discarded without forwarding.",
                        validateOrReject.dlqDestination());
                return null;
            }

            dlqSender.send(payload, headers, Objects.requireNonNull(dlq), validationEx, messageId);
            return null;
        }

        return joinPoint.proceed();
    }

    // -------------------------------------------------------------------------

    private void validatePayload(Object payload, Class<?> expectedType) {
        if (payload == null) {
            throw new IllegalArgumentException("Payload must not be null");
        }
        if (!expectedType.isInstance(payload)) {
            throw new IllegalArgumentException(String.format(
                    "Payload must be of type %s, but received %s",
                    expectedType.getSimpleName(), payload.getClass().getSimpleName()));
        }
    }

    private String resolve(String raw) {
        return raw == null ? null : env.resolvePlaceholders(raw);
    }

    private static boolean looksUnresolved(String value) {
        return value != null && (value.contains("${") || value.contains("}"));
    }

    /**
     * Extrai o messageId do header JMS configurado em
     * {@link ValidateOrReject#messageIdHeader()}. Retorna {@code "unknown"} se
     * o header não estiver presente — sem dependência de nenhum tipo de domínio.
     */
    private String extractMessageId(Map<String, Object> headers, String messageIdHeader) {
        if (headers == null) return "unknown";
        Object value = headers.get(messageIdHeader);
        return value != null ? value.toString() : "unknown";
    }
}
