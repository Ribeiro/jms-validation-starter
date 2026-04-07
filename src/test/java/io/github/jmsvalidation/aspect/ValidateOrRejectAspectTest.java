package io.github.jmsvalidation.aspect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.util.HashMap;
import java.util.Map;
import org.aspectj.lang.ProceedingJoinPoint;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.env.Environment;
import io.github.jmsvalidation.annotation.ValidateOrReject;
import io.github.jmsvalidation.exception.MessageProcessingException;
import io.github.jmsvalidation.messaging.DlqSender;
import jakarta.jms.Message;
import jakarta.jms.Session;

/**
 * Testes unitários do {@link ValidateOrRejectAspect}.
 *
 * <p>Cobre:
 * <ul>
 *   <li>Happy path — payload válido, listener executado normalmente.</li>
 *   <li>Roteamento para DLQ — payload nulo, tipo errado, destination inválido.</li>
 *   <li>Extração de messageId — via header configurável e fallback "unknown".</li>
 *   <li>Propagação de exceções do {@link DlqSender}.</li>
 *   <li>Identificação de argumentos JMS internos (Message, Session).</li>
 * </ul>
 *
 * <p>O retry exponencial do {@link DlqSender} é testado em
 * {@link DlqSenderTest}. Aqui o {@code DlqSender} é mockado — do ponto de
 * vista do aspect, ele é uma caixa preta que recebe ou lança.
 */
@SuppressWarnings("null") // Mockito matchers retornam @Nullable — incompatível com análise estática de null
@ExtendWith(MockitoExtension.class)
@DisplayName("ValidateOrRejectAspect")
class ValidateOrRejectAspectTest {

    @Mock
    private DlqSender dlqSender;

    @Mock
    private Environment env;

    @Mock
    private ProceedingJoinPoint joinPoint;

    @Mock
    private ValidateOrReject annotation;

    @InjectMocks
    private ValidateOrRejectAspect aspect;

    private Map<String, Object> headers;
    private Object[] args;

    @BeforeEach
    void setUp() {
        headers = new HashMap<>();
        headers.put("JMSMessageID", "ID:test-123");

        args = new Object[]{ "payload", headers, mock(Session.class) };

        lenient().when(env.resolvePlaceholders(anyString()))
                .thenAnswer(inv -> inv.getArgument(0));

        lenient().when(annotation.messageIdHeader()).thenReturn("JMSMessageID");
        lenient().when(annotation.expectedType()).thenAnswer(inv -> (Class<?>) String.class);
    }

    // =========================================================================
    // Happy path
    // =========================================================================

    @Nested
    @DisplayName("Payload válido")
    class HappyPath {

        @Test
        @DisplayName("deve chamar joinPoint.proceed() e retornar resultado quando payload é válido")
        void shouldProceedWhenPayloadIsValid() throws Throwable {
            when(joinPoint.getArgs()).thenReturn(args);
            when(joinPoint.proceed()).thenReturn("resultado");

            Object result = aspect.interceptJmsListener(joinPoint, annotation);

            assertThat(result).isEqualTo("resultado");
            verify(joinPoint).proceed();
            verify(dlqSender, never()).send(any(), any(), anyString(), any(), anyString());
        }

        @Test
        @DisplayName("deve ignorar argumentos Message e Session ao identificar o payload")
        void shouldIgnoreJmsInternalArguments() throws Throwable {
            Object payload = new Object();
            args = new Object[]{ payload, headers, mock(Message.class), mock(Session.class) };
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.expectedType()).thenAnswer(inv -> (Class<?>) Object.class);
            when(joinPoint.proceed()).thenReturn("ok");

            Object result = aspect.interceptJmsListener(joinPoint, annotation);

            assertThat(result).isEqualTo("ok");
            verify(joinPoint).proceed();
        }

        @Test
        @DisplayName("deve propagar exceção lançada pelo listener sem interceptar")
        void shouldPropagateListenerException() throws Throwable {
            when(joinPoint.getArgs()).thenReturn(args);
            when(joinPoint.proceed()).thenThrow(new RuntimeException("falha de negócio"));

            assertThatThrownBy(() -> aspect.interceptJmsListener(joinPoint, annotation))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("falha de negócio");

            verify(dlqSender, never()).send(any(), any(), anyString(), any(), anyString());
        }
    }

    // =========================================================================
    // Roteamento para DLQ
    // =========================================================================

    @Nested
    @DisplayName("Roteamento para DLQ")
    class DlqRouting {

        @Test
        @DisplayName("deve encaminhar para DLQ e retornar null quando payload é nulo")
        void shouldSendToDlqWhenPayloadIsNull() throws Throwable {
            args[0] = null;
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.dlqDestination()).thenReturn("QUEUE.DLQ");
            doNothing().when(dlqSender).send(any(), any(), anyString(), any(), anyString());

            Object result = aspect.interceptJmsListener(joinPoint, annotation);

            assertThat(result).isNull();
            verify(joinPoint, never()).proceed();

            ArgumentCaptor<Exception> errorCaptor = ArgumentCaptor.forClass(Exception.class);
            verify(dlqSender).send(
                    isNull(), eq(headers), eq("QUEUE.DLQ"),
                    errorCaptor.capture(), eq("ID:test-123"));

            assertThat(errorCaptor.getValue())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Payload must not be null");
        }

        @Test
        @DisplayName("deve encaminhar para DLQ quando payload tem tipo incorreto")
        void shouldSendToDlqWhenPayloadTypeIsWrong() throws Throwable {
            args[0] = 42;
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.dlqDestination()).thenReturn("QUEUE.DLQ");
            doNothing().when(dlqSender).send(any(), any(), anyString(), any(), anyString());

            Object result = aspect.interceptJmsListener(joinPoint, annotation);

            assertThat(result).isNull();
            verify(joinPoint, never()).proceed();

            ArgumentCaptor<Exception> errorCaptor = ArgumentCaptor.forClass(Exception.class);
            verify(dlqSender).send(
                    eq(42), eq(headers), eq("QUEUE.DLQ"),
                    errorCaptor.capture(), anyString());

            assertThat(errorCaptor.getValue())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("String")
                    .hasMessageContaining("Integer");
        }

        @Test
        @DisplayName("deve descartar mensagem sem DLQ quando dlqDestination é vazio")
        void shouldDiscardWhenDlqDestinationIsEmpty() throws Throwable {
            args[0] = null;
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.dlqDestination()).thenReturn("");

            Object result = aspect.interceptJmsListener(joinPoint, annotation);

            assertThat(result).isNull();
            verify(dlqSender, never()).send(any(), any(), anyString(), any(), anyString());
        }

        @Test
        @DisplayName("deve descartar mensagem sem DLQ quando placeholder não resolvido")
        void shouldDiscardWhenDlqDestinationIsUnresolved() throws Throwable {
            args[0] = null;
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.dlqDestination()).thenReturn("${queue.missing.property}");
            when(env.resolvePlaceholders("${queue.missing.property}"))
                    .thenReturn("${queue.missing.property}");

            Object result = aspect.interceptJmsListener(joinPoint, annotation);

            assertThat(result).isNull();
            verify(dlqSender, never()).send(any(), any(), anyString(), any(), anyString());
        }

        @Test
        @DisplayName("deve resolver placeholder de dlqDestination antes de enviar")
        void shouldResolvePlaceholderInDlqDestination() throws Throwable {
            args[0] = null;
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.dlqDestination()).thenReturn("${queue.dlq}");
            when(env.resolvePlaceholders("${queue.dlq}")).thenReturn("QUEUE.ORDERS.DLQ");
            doNothing().when(dlqSender).send(any(), any(), anyString(), any(), anyString());

            aspect.interceptJmsListener(joinPoint, annotation);

            verify(dlqSender).send(any(), any(), eq("QUEUE.ORDERS.DLQ"), any(), anyString());
        }

        @Test
        @DisplayName("deve lidar com headers nulos sem lançar NullPointerException")
        void shouldHandleNullHeadersGracefully() throws Throwable {
            args = new Object[]{ null, null, mock(Session.class) };
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.dlqDestination()).thenReturn("QUEUE.DLQ");
            doNothing().when(dlqSender).send(any(), any(), anyString(), any(), anyString());

            Object result = aspect.interceptJmsListener(joinPoint, annotation);

            assertThat(result).isNull();
            verify(dlqSender).send(isNull(), isNull(), eq("QUEUE.DLQ"), any(), eq("unknown"));
        }
    }

    // =========================================================================
    // Extração de messageId
    // =========================================================================

    @Nested
    @DisplayName("Extração de messageId")
    class MessageIdExtraction {

        @Test
        @DisplayName("deve usar o header configurado em messageIdHeader para extrair o messageId")
        void shouldUseConfiguredHeaderToExtractMessageId() throws Throwable {
            headers.put("X-Custom-Id", "custom-456");
            when(annotation.messageIdHeader()).thenReturn("X-Custom-Id");
            when(annotation.expectedType()).thenAnswer(inv -> (Class<?>) Object.class);
            when(joinPoint.getArgs()).thenReturn(args);
            when(joinPoint.proceed()).thenReturn(null);

            aspect.interceptJmsListener(joinPoint, annotation);

            verify(joinPoint).proceed();
        }

        @Test
        @DisplayName("deve retornar 'unknown' quando header de messageId não está presente")
        void shouldReturnUnknownWhenMessageIdHeaderIsMissing() throws Throwable {
            headers.remove("JMSMessageID");
            args[0] = null;
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.dlqDestination()).thenReturn("QUEUE.DLQ");
            doNothing().when(dlqSender).send(any(), any(), anyString(), any(), anyString());

            aspect.interceptJmsListener(joinPoint, annotation);

            verify(dlqSender).send(any(), any(), anyString(), any(), eq("unknown"));
        }

        @Test
        @DisplayName("deve retornar 'unknown' quando headers são nulos")
        void shouldReturnUnknownWhenHeadersAreNull() throws Throwable {
            args = new Object[]{ null, null, mock(Session.class) };
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.dlqDestination()).thenReturn("QUEUE.DLQ");
            doNothing().when(dlqSender).send(any(), any(), anyString(), any(), anyString());

            aspect.interceptJmsListener(joinPoint, annotation);

            verify(dlqSender).send(any(), any(), anyString(), any(), eq("unknown"));
        }
    }

    // =========================================================================
    // Propagação de exceções do DlqSender
    // =========================================================================

    @Nested
    @DisplayName("Propagação de exceções do DlqSender")
    class DlqSenderExceptionPropagation {

        @Test
        @DisplayName("deve propagar MessageProcessingException quando DlqSender lança após retries")
        void shouldPropagateDlqFailureException() throws Throwable {
            args[0] = null;
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.dlqDestination()).thenReturn("QUEUE.DLQ");

            doThrow(new MessageProcessingException(
                    "Failed to send message to DLQ after all retries: QUEUE.DLQ",
                    "ID:test-123", headers,
                    MessageProcessingException.Reason.DLQ_FAILURE,
                    new RuntimeException("broker unavailable")))
                    .when(dlqSender).send(any(), any(), anyString(), any(), anyString());

            assertThatThrownBy(() -> aspect.interceptJmsListener(joinPoint, annotation))
                    .isInstanceOf(MessageProcessingException.class)
                    .hasMessageContaining("Failed to send message to DLQ")
                    .satisfies(ex -> {
                        MessageProcessingException mpe = (MessageProcessingException) ex;
                        assertThat(mpe.getReason())
                                .isEqualTo(MessageProcessingException.Reason.DLQ_FAILURE);
                    });
        }

        @Test
        @DisplayName("deve propagar MessageProcessingException de SERIALIZATION quando payload não pode ser serializado")
        void shouldPropagateSerializationException() throws Throwable {
            args[0] = null;
            when(joinPoint.getArgs()).thenReturn(args);
            when(annotation.dlqDestination()).thenReturn("QUEUE.DLQ");

            doThrow(new MessageProcessingException(
                    "Failed to serialize DLQ message payload",
                    "ID:test-123", headers,
                    MessageProcessingException.Reason.SERIALIZATION,
                    new RuntimeException("serialization error")))
                    .when(dlqSender).send(any(), any(), anyString(), any(), anyString());

            assertThatThrownBy(() -> aspect.interceptJmsListener(joinPoint, annotation))
                    .isInstanceOf(MessageProcessingException.class)
                    .satisfies(ex -> {
                        MessageProcessingException mpe = (MessageProcessingException) ex;
                        assertThat(mpe.getReason())
                                .isEqualTo(MessageProcessingException.Reason.SERIALIZATION);
                    });
        }

        @Test
        @DisplayName("não deve interceptar exceções lançadas pelo listener após validação bem-sucedida")
        void shouldNotInterceptListenerExceptions() throws Throwable {
            when(joinPoint.getArgs()).thenReturn(args);
            when(joinPoint.proceed()).thenThrow(new RuntimeException("db timeout"));

            assertThatThrownBy(() -> aspect.interceptJmsListener(joinPoint, annotation))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("db timeout");

            verify(dlqSender, never()).send(any(), any(), anyString(), any(), anyString());
        }
    }
}