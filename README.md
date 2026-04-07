# jms-validation-spring-boot-starter

Spring Boot Starter que fornece validação declarativa de payloads JMS com
encaminhamento automático para DLQ via `@ValidateOrReject`.

---

## Índice

1. [Visão geral](#1-visão-geral)
2. [Pré-requisitos](#2-pré-requisitos)
3. [Instalação](#3-instalação)
4. [Tutorial passo a passo](#4-tutorial-passo-a-passo)
   - [Passo 1 — Configurar o ConnectionFactory e o JmsTransactionManager](#passo-1--configurar-o-connectionfactory-e-o-jmstransactionmanager)
   - [Passo 2 — Configurar o JmsListenerContainerFactory](#passo-2--configurar-o-jmslistenercontainerfactory)
   - [Passo 3 — Criar o modelo de evento](#passo-3--criar-o-modelo-de-evento)
   - [Passo 4 — Anotar o listener com @ValidateOrReject](#passo-4--anotar-o-listener-com-validateorreject)
   - [Passo 5 — Configurar as filas no application.yml](#passo-5--configurar-as-filas-no-applicationyml)
   - [Passo 6 — Verificar o fluxo de DLQ](#passo-6--verificar-o-fluxo-de-dlq)
5. [Transação JMS — atomicidade entre consumo e DLQ](#5-transação-jms--atomicidade-entre-consumo-e-dlq)
6. [Referência da anotação @ValidateOrReject](#6-referência-da-anotação-validateorreject)
7. [Comportamento detalhado](#7-comportamento-detalhado)
8. [Customização](#8-customização)
9. [Dependências transitivas](#9-dependências-transitivas)

---

## 1. Visão geral

O starter intercepta qualquer método `@JmsListener` anotado com
`@ValidateOrReject` e executa automaticamente:

- **Validação de tipo** do payload deserializado pelo `MessageConverter`.
- **Encaminhamento atômico para DLQ** com retry exponencial em caso de payload
  inválido ou falha de deserialização.
- **Rollback da sessão JMS** quando a infraestrutura falha (banco indisponível,
  timeout etc.), garantindo reentrega pelo broker.

O projeto consumidor não precisa de nenhuma anotação extra em `Application.java`
— o starter ativa `@EnableRetry` e `@EnableAspectJAutoProxy` via
auto-configuration.

---

## 2. Pré-requisitos

| Requisito | Versão mínima |
|---|---|
| Java | 21 |
| Spring Boot | 3.x |
| Broker JMS | IBM MQ 9+, ActiveMQ Artemis ou equivalente |

O starter **não inclui** o driver do broker. O projeto consumidor é responsável
por declarar o `ConnectionFactory` correspondente ao broker em uso.

---

## 3. Instalação

Adicione a dependência ao `pom.xml` do projeto consumidor:

```xml
<dependency>
    <groupId>io.github.jmsvalidation</groupId>
    <artifactId>jms-validation-spring-boot-starter</artifactId>
    <version>1.0.0</version>
</dependency>
```

Se o projeto usar IBM MQ, adicione também o driver:

```xml
<dependency>
    <groupId>com.ibm.mq</groupId>
    <artifactId>com.ibm.mq.allclient</artifactId>
    <version>9.3.3.0</version>
</dependency>
```

---

## 4. Tutorial passo a passo

Esta seção apresenta a integração completa do starter em um projeto Spring Boot
que consome mensagens de uma fila IBM MQ e encaminha mensagens inválidas para
uma DLQ.

### Passo 1 — Configurar o ConnectionFactory e o JmsTransactionManager

Crie uma classe `@Configuration` dedicada à infraestrutura JMS. O
`JmsTransactionManager` é **obrigatório** para que o envio à DLQ participe da
mesma transação do listener (ver [Seção 5](#5-transação-jms--atomicidade-entre-consumo-e-dlq)).

```java
@Configuration
public class JmsConfig {

    /**
     * JmsTransactionManager vincula a sessão JMS à thread via
     * TransactionSynchronizationManager. O DlqSender do starter detecta essa
     * sessão e reutiliza a mesma transação do listener.
     */
    @Bean
    public JmsTransactionManager jmsTransactionManager(ConnectionFactory connectionFactory) {
        return new JmsTransactionManager(connectionFactory);
    }

    /**
     * MessageConverter baseado em Jackson. Se este bean já existir no contexto,
     * o starter não registrará o seu próprio — @ConditionalOnMissingBean.
     */
    @Bean
    public MessageConverter jacksonJmsMessageConverter(ObjectMapper objectMapper) {
        MappingJackson2MessageConverter converter = new MappingJackson2MessageConverter();
        converter.setTargetType(MessageType.TEXT);
        converter.setTypeIdPropertyName("_type");
        converter.setObjectMapper(objectMapper);
        return converter;
    }
}
```

### Passo 2 — Configurar o JmsListenerContainerFactory

O factory precisa ter `sessionTransacted = true` e referenciar o
`JmsTransactionManager` do passo anterior. O nome do bean deve coincidir com o
atributo `containerFactory` do `@JmsListener`.

```java
@Bean
public DefaultJmsListenerContainerFactory jmsListenerContainerFactory(
        ConnectionFactory connectionFactory,
        MessageConverter messageConverter,
        JmsTransactionManager jmsTransactionManager) {

    DefaultJmsListenerContainerFactory factory = new DefaultJmsListenerContainerFactory();
    factory.setConnectionFactory(connectionFactory);
    factory.setMessageConverter(messageConverter);
    factory.setSessionTransacted(true);
    factory.setTransactionManager(jmsTransactionManager); // vincula sessão à thread
    factory.setConcurrency("${ibm.mq.listener.concurrency:5-20}");
    return factory;
}
```

### Passo 3 — Criar o modelo de evento

Defina a classe que representa o payload esperado na fila. O
`MappingJackson2MessageConverter` deserializará o JSON recebido para esta classe
antes que o aspect execute a validação de tipo.

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    @NotBlank
    private String orderId;

    @NotNull
    private String customerId;

    @NotNull
    private BigDecimal amount;

    private OffsetDateTime timestamp;
}
```

### Passo 4 — Anotar o listener com @ValidateOrReject

Adicione `@ValidateOrReject` ao método listener declarando o tipo esperado e o
destino da DLQ. O starter intercepta o método antes de executá-lo, valida o
payload e encaminha para DLQ automaticamente se necessário.

```java
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderConsumerService {

    private final OrderService orderService;

    @JmsListener(
        destination      = "${queue.orders}",
        containerFactory = "jmsListenerContainerFactory"
    )
    @ValidateOrReject(
        dlqDestination  = "${queue.orders.dlq}",
        expectedType    = OrderEvent.class,
        messageIdHeader = "JMSMessageID"        // atributo opcional, este é o default
    )
    public void onMessage(@Payload OrderEvent event,
                          @Headers Map<String, Object> headers,
                          Message jmsMessage,
                          Session session) {

        log.info("Processando pedido [{}]", event.getOrderId());

        try {
            orderService.process(event);
        } catch (DataIntegrityViolationException dup) {
            // Duplicata identificada pelo banco — ignora sem rollback
            log.warn("Pedido [{}] já processado, ignorando.", event.getOrderId());
        } catch (Exception e) {
            // Falha de infraestrutura — relança para acionar rollback e reentrega
            log.error("Falha ao processar pedido [{}].", event.getOrderId(), e);
            throw new RuntimeException("Falha ao processar OrderEvent", e);
        }
    }
}
```

> **Nota:** o método pode receber qualquer combinação de `@Payload`, `@Headers`,
> `Message` e `Session` — o aspect identifica cada argumento pelo tipo e extrai
> payload e headers automaticamente.

### Passo 5 — Configurar as filas no application.yml

```yaml
spring:
  jackson:
    serialization:
      write-dates-as-timestamps: false
    time-zone: America/Sao_Paulo

ibm:
  mq:
    queue-manager: QM1
    channel: DEV.ADMIN.SVRCONN
    conn-name: localhost(1414)
    user: admin
    password: passw0rd
    listener:
      concurrency: "5-20"

queue:
  orders: QUEUE.ORDERS
  orders.dlq: QUEUE.ORDERS.DLQ
```

### Passo 6 — Verificar o fluxo de DLQ

Ao enviar uma mensagem com tipo incorreto (ex.: payload `String` para uma fila
que espera `OrderEvent`), o starter vai:

1. Recusar o payload antes de chamar `onMessage`.
2. Serializar o payload original em um `DlqMessage` com `errorType`,
   `errorMessage`, `timestamp` e `originalHeaders`.
3. Tentar enviar à fila `QUEUE.ORDERS.DLQ` com retry exponencial.
4. Retornar normalmente → a sessão faz commit → mensagem original é consumida e
   DLQ recebe, atomicamente.

O `DlqMessage` entregue na DLQ tem esta estrutura:

```json
{
  "originalPayload": "{\"texto\": \"payload inválido\"}",
  "errorMessage": "Payload must be of type OrderEvent, but received String",
  "errorType": "IllegalArgumentException",
  "timestamp": "2026-04-07T11:30:00-03:00",
  "originalHeaders": {
    "JMSMessageID": "ID:abc123",
    "JMSXDeliveryCount": 1
  }
}
```

Um consumer da DLQ pode usar esses campos para alertas, reprocessamento manual
ou análise de causa raiz.

---

## 5. Transação JMS — atomicidade entre consumo e DLQ

O starter cria um `JmsTemplate` dedicado (`jmsValidationDlqTemplate`) com
`sessionTransacted = true` para uso exclusivo do `DlqSender`. Porém,
`sessionTransacted = true` no template isoladamente **não** é suficiente para
garantir atomicidade — ele apenas transaciona cada operação do template
individualmente.

Para que o envio à DLQ participe da **mesma transação** do listener, o projeto
consumidor precisa satisfazer dois requisitos descritos nos Passos 1 e 2:
declarar um `JmsTransactionManager` e configurar o factory com
`setTransactionManager()`. Com isso, o Spring detecta a sessão JMS já vinculada
à thread via `ConnectionFactoryUtils.getTransactionalResourceHolder()` e a
reutiliza ao invés de abrir uma nova.

### Fluxo com transação configurada corretamente

```
Listener recebe mensagem
        │
        ▼
Spring abre sessão JMS transacionada e vincula à thread
        │
        ├─── payload válido ──────────────────────────────────────────────────┐
        │         processamento normal                                         │
        │                                                                      ▼
        │                                                               commit → mensagem consumida
        │
        ├─── payload inválido ────────────────────────────────────────────────┐
        │         DlqSender detecta sessão vinculada e reutiliza              │
        │         send à DLQ + consumo da original = mesmo commit             │
        │                                                                      ▼
        │                                                               commit → original consumida
        │                                                                    + DLQ recebe, atomicamente
        │
        └─── falha de infraestrutura ─────────────────────────────────────────┐
                  RuntimeException propaga                                     │
                                                                               ▼
                                                                        rollback → mensagem reenviada
```

### Riscos sem o JmsTransactionManager

O `DlqSender` opera em sessão independente da sessão do listener. Dois cenários
de inconsistência tornam-se possíveis:

- O send à DLQ é confirmado, mas o listener faz rollback depois → mensagem some
  da fila original **e** aparece na DLQ sem ter sido descartada pelo listener.
- O listener faz commit, mas o send à DLQ falha após todos os retries → a
  mensagem original é consumida e não chega à DLQ — **perda silenciosa**.

---

## 6. Referência da anotação @ValidateOrReject

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface ValidateOrReject {
    String dlqDestination()  default "";           // fila DLQ (suporta placeholders)
    Class<?> expectedType()  default Object.class; // tipo esperado do payload
    String messageIdHeader() default "JMSMessageID"; // header usado para rastreabilidade
}
```

| Atributo | Obrigatório | Descrição |
|---|---|---|
| `dlqDestination` | Recomendado | Nome da fila DLQ. Suporta `${...}`. Se vazio ou não resolvido, a mensagem é descartada com log de aviso. |
| `expectedType` | Recomendado | Classe esperada do payload após deserialização. O aspect faz `expectedType.isInstance(payload)`. |
| `messageIdHeader` | Não | Header JMS usado nos logs e na `MessageProcessingException`. Default: `"JMSMessageID"`. |

---

## 7. Comportamento detalhado

| Situação | O que o starter faz |
|---|---|
| Payload do tipo correto, sem exceção | `joinPoint.proceed()` — listener executa normalmente |
| Payload nulo | Encaminha para DLQ com `errorType: IllegalArgumentException` |
| Payload de tipo diferente do `expectedType` | Encaminha para DLQ com mensagem descrevendo o tipo recebido |
| DLQ send falha (transiente) | Retry exponencial: 1 s → 2 s → 4 s → 8 s (máx. 4 tentativas, jitter aleatório) |
| Todas as tentativas de DLQ falham | Lança `MessageProcessingException(DLQ_FAILURE)` → rollback → reentrega pelo broker |
| `dlqDestination` vazio ou placeholder não resolvido | Log de aviso, mensagem descartada sem encaminhamento |
| Exceção lançada pelo listener (`onMessage`) | Não interceptada pelo aspect — propaga normalmente para o container JMS |

---

## 8. Customização

### Sobrescrever a política de retry do DlqSender

Declare um bean `DlqSender` próprio — o auto-configure usa
`@ConditionalOnMissingBean` e não registrará o seu:

```java
@Bean
public DlqSender dlqSender(
        @Qualifier("jmsValidationDlqTemplate") JmsTemplate dlqTemplate,
        ObjectMapper objectMapper) {

    return new DlqSender(dlqTemplate, objectMapper) {
        @Override
        @Retryable(maxAttempts = 2, backoff = @Backoff(delay = 500))
        public void send(Object payload, Map<String, Object> headers,
                         String dlqDestination, Exception originalError,
                         String messageId) {
            super.send(payload, headers, dlqDestination, originalError, messageId);
        }
    };
}
```

### Sobrescrever o JmsTemplate da DLQ

Declare um bean com o nome qualificado `jmsValidationDlqTemplate`:

```java
@Bean("jmsValidationDlqTemplate")
public JmsTemplate jmsValidationDlqTemplate(ConnectionFactory connectionFactory,
                                             MessageConverter messageConverter) {
    JmsTemplate template = new JmsTemplate(connectionFactory);
    template.setSessionTransacted(true);
    template.setMessageConverter(messageConverter);
    template.setDeliveryPersistent(true); // exemplo de customização
    return template;
}
```

### Desabilitar o starter completamente

```yaml
jms:
  validation:
    enabled: false
```

### Usar um MessageConverter personalizado

Declare um bean `MessageConverter` no projeto consumidor — o starter detecta
via `@ConditionalOnMissingBean(MessageConverter.class)` e não registra o seu.

### Tratar MessageProcessingException no ErrorHandler

Para controle fino sobre o que acontece quando o `DlqSender` esgota os retries,
configure um `ErrorHandler` no factory:

```java
factory.setErrorHandler(e -> {
    if (e.getCause() instanceof MessageProcessingException mpe
            && mpe.getReason() == Reason.DLQ_FAILURE) {
        alertService.sendAlert("DLQ indisponível para messageId: " + mpe.getMessageId());
    }
    throw new RuntimeException(e); // garante rollback
});
```

---

## 9. Dependências transitivas

| Dependência | Escopo |
|---|---|
| `spring-boot-starter-aop` | compile |
| `spring-retry` | compile |
| `spring-jms` | compile |
| `jakarta.jms-api` | compile |
| `jackson-databind` | compile |
| `jackson-datatype-jsr310` | compile |
| `lombok` | provided (annotation processor) |
