package io.github.jmsvalidation.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.retry.annotation.EnableRetry;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.jmsvalidation.exception.MessageProcessingException;
import io.github.jmsvalidation.model.DlqMessage;

/**
 * Testes do {@link DlqSender}.
 *
 * <p>Estruturado em duas classes aninhadas:
 * <ul>
 *   <li>{@link UnitTests} — testa a lógica de negócio (construção do
 *       {@link DlqMessage}, serialização, recover) com Mockito puro, sem
 *       contexto Spring.</li>
 *   <li>{@link RetryIntegrationTests} — testa o comportamento de retry
 *       exponencial e o {@code @Recover} com um contexto Spring mínimo.
 *       {@code @Retryable} opera via proxy AOP e não funciona em chamadas
 *       diretas (sem proxy).</li>
 * </ul>
 */
@DisplayName("DlqSender")
class DlqSenderTest {

    // =========================================================================
    // Testes unitários — sem contexto Spring
    // =========================================================================

    @Nested
    @DisplayName("Unitários — lógica de construção e envio")
    @ExtendWith(MockitoExtension.class)
    @SuppressWarnings("null") // Mockito matchers retornam @Nullable — incompatível com análise estática de null
    class UnitTests {

        @Mock
        private JmsTemplate jmsTemplate;

        @Mock
        private ObjectMapper objectMapper;

        private DlqSender dlqSender;

        private static final String DLQ        = "QUEUE.DLQ";
        private static final String MESSAGE_ID = "ID:unit-001";
        private static final Map<String, Object> HEADERS = Map.of("JMSMessageID", MESSAGE_ID);

        @BeforeEach
        void setUp() {
            dlqSender = new DlqSender(jmsTemplate, objectMapper);
        }

        @Test
        @DisplayName("deve construir DlqMessage com todos os campos e enviar ao broker")
        void shouldBuildDlqMessageAndSend() throws JsonProcessingException {
            String payload = "payload-original";
            RuntimeException originalError = new RuntimeException("tipo inválido");
            when(objectMapper.writeValueAsString(payload)).thenReturn("\"payload-original\"");

            dlqSender.send(payload, HEADERS, DLQ, originalError, MESSAGE_ID);

            ArgumentCaptor<Object> msgCaptor = ArgumentCaptor.forClass(Object.class);
            verify(jmsTemplate).convertAndSend(eq(DLQ), msgCaptor.capture());

            DlqMessage dlqMessage = (DlqMessage) msgCaptor.getValue();
            assertThat(dlqMessage.getOriginalPayload()).isEqualTo("\"payload-original\"");
            assertThat(dlqMessage.getErrorMessage()).isEqualTo("tipo inválido");
            assertThat(dlqMessage.getErrorType()).isEqualTo("RuntimeException");
            assertThat(dlqMessage.getTimestamp()).isNotNull();
            assertThat(dlqMessage.getOriginalHeaders()).isEqualTo(HEADERS);
        }

        @Test
        @DisplayName("deve usar '<payload unavailable>' quando payload é nulo")
        void shouldUseUnavailablePlaceholderForNullPayload() {
            RuntimeException error = new IllegalArgumentException("Payload must not be null");

            dlqSender.send(null, HEADERS, DLQ, error, MESSAGE_ID);

            ArgumentCaptor<Object> msgCaptor = ArgumentCaptor.forClass(Object.class);
            verify(jmsTemplate).convertAndSend(eq(DLQ), msgCaptor.capture());

            DlqMessage dlqMessage = (DlqMessage) msgCaptor.getValue();
            assertThat(dlqMessage.getOriginalPayload()).isEqualTo("<payload unavailable>");
        }

        @Test
        @DisplayName("deve lançar MessageProcessingException com SERIALIZATION quando ObjectMapper falha")
        void shouldThrowSerializationExceptionWhenObjectMapperFails() throws JsonProcessingException {
            Object payload = new Object();
            when(objectMapper.writeValueAsString(payload))
                    .thenThrow(new JsonProcessingException("falha de serialização") {});

            // S5778: catchThrowable isola a invocação que pode lançar
            Throwable thrown = catchThrowable(() ->
                    dlqSender.send(payload, HEADERS, DLQ, new RuntimeException("erro"), MESSAGE_ID));

            assertThat(thrown)
                    .isInstanceOf(MessageProcessingException.class)
                    .hasMessageContaining("Failed to serialize DLQ message payload")
                    .satisfies(ex -> {
                        MessageProcessingException mpe = (MessageProcessingException) ex;
                        assertThat(mpe.getReason())
                                .isEqualTo(MessageProcessingException.Reason.SERIALIZATION);
                        assertThat(mpe.getMessageId()).isEqualTo(MESSAGE_ID);
                    });
        }

        @Test
        @DisplayName("deve aceitar headers nulos sem NullPointerException")
        void shouldAcceptNullHeaders() throws JsonProcessingException {
            when(objectMapper.writeValueAsString(any())).thenReturn("{}");

            dlqSender.send("payload", null, DLQ, new RuntimeException("erro"), MESSAGE_ID);

            ArgumentCaptor<Object> msgCaptor = ArgumentCaptor.forClass(Object.class);
            verify(jmsTemplate).convertAndSend(eq(DLQ), msgCaptor.capture());

            DlqMessage dlqMessage = (DlqMessage) msgCaptor.getValue();
            assertThat(dlqMessage.getOriginalHeaders()).isNull();
        }

        @Test
        @DisplayName("recoverDlqSend deve lançar MessageProcessingException com DLQ_FAILURE")
        void shouldThrowDlqFailureOnRecover() {
            RuntimeException brokerError = new RuntimeException("broker down");

            // S5778: catchThrowable isola a invocação que pode lançar
            Throwable thrown = catchThrowable(() ->
                    dlqSender.recoverDlqSend(brokerError, "payload", HEADERS, DLQ,
                            new RuntimeException("original"), MESSAGE_ID));

            assertThat(thrown)
                    .isInstanceOf(MessageProcessingException.class)
                    .hasMessageContaining(DLQ)
                    .satisfies(ex -> {
                        MessageProcessingException mpe = (MessageProcessingException) ex;
                        assertThat(mpe.getReason())
                                .isEqualTo(MessageProcessingException.Reason.DLQ_FAILURE);
                        assertThat(mpe.getMessageId()).isEqualTo(MESSAGE_ID);
                        assertThat(mpe.getCause()).isSameAs(brokerError);
                    });
        }
    }

    // =========================================================================
    // Testes de integração de retry — com contexto Spring
    // =========================================================================

    /**
     * Testa o comportamento de retry e recover do {@link DlqSender} via proxy Spring.
     * {@code @Retryable} opera via proxy AOP — chamadas diretas ao objeto ignoram
     * a anotação silenciosamente.
     */
    @Nested
    @DisplayName("Integração — retry e recover via proxy Spring")
    @SpringBootTest(classes = RetryIntegrationTests.TestConfig.class)
    @SuppressWarnings("null") // Mockito matchers retornam @Nullable — incompatível com análise estática de null
    class RetryIntegrationTests {

        @Configuration
        @EnableRetry
        static class TestConfig {

            @Bean
            public ObjectMapper objectMapper() {
                return new ObjectMapper();
            }

            @Bean
            public DlqSender dlqSender(JmsTemplate jmsTemplate, ObjectMapper objectMapper) {
                return new DlqSender(jmsTemplate, objectMapper);
            }
        }

        @Autowired
        private DlqSender dlqSender;

        // @MockitoBean substitui @MockBean depreciado desde Spring Boot 3.4.0
        @MockitoBean
        private JmsTemplate jmsTemplate;

        private static final String DLQ        = "QUEUE.DLQ";
        private static final String MESSAGE_ID = "ID:retry-001";
        private static final Map<String, Object> HEADERS = Map.of("JMSMessageID", MESSAGE_ID);

        @Test
        @DisplayName("deve tentar o envio 4 vezes antes de acionar o recover")
        void shouldRetry4TimesBeforeRecovery() {
            doThrow(new RuntimeException("broker instável"))
                    .when(jmsTemplate).convertAndSend(DLQ, (Object) null);
            doThrow(new RuntimeException("broker instável"))
                    .when(jmsTemplate).convertAndSend(eq(DLQ), any(Object.class));

            // S5778: catchThrowable isola a invocação que pode lançar
            Throwable thrown = catchThrowable(() ->
                    dlqSender.send("payload", HEADERS, DLQ,
                            new RuntimeException("erro original"), MESSAGE_ID));

            assertThat(thrown)
                    .isInstanceOf(MessageProcessingException.class)
                    .satisfies(ex -> assertThat(((MessageProcessingException) ex).getReason())
                            .isEqualTo(MessageProcessingException.Reason.DLQ_FAILURE));

            // maxAttempts = 4: 1 tentativa original + 3 retries
            verify(jmsTemplate, times(4)).convertAndSend(eq(DLQ), any(Object.class));
        }

        @Test
        @DisplayName("deve ter sucesso na segunda tentativa sem acionar o recover")
        void shouldSucceedOnSecondAttemptWithoutRecover() {
            doThrow(new RuntimeException("falha transiente"))
                    .doNothing()
                    .when(jmsTemplate).convertAndSend(eq(DLQ), any(Object.class));

            dlqSender.send("payload", HEADERS, DLQ,
                    new RuntimeException("erro original"), MESSAGE_ID);

            // 1 falha + 1 sucesso = 2 chamadas
            verify(jmsTemplate, times(2)).convertAndSend(eq(DLQ), any(Object.class));
        }

        @Test
        @DisplayName("deve ter sucesso na primeira tentativa sem retry")
        void shouldSucceedOnFirstAttempt() {
            dlqSender.send("payload", HEADERS, DLQ,
                    new RuntimeException("erro original"), MESSAGE_ID);

            verify(jmsTemplate, times(1)).convertAndSend(eq(DLQ), any(Object.class));
        }
    }
}