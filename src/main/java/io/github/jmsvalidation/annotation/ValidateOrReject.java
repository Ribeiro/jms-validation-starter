package io.github.jmsvalidation.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marca um método listener JMS para validação automática do payload e
 * encaminhamento para DLQ em caso de falha.
 *
 * <p>O aspect {@link io.github.jmsvalidation.aspect.ValidateOrRejectAspect}
 * intercepta qualquer método anotado com {@code @ValidateOrReject}, verifica se
 * o payload corresponde ao tipo esperado e, em caso de falha, delega o
 * encaminhamento para {@link io.github.jmsvalidation.messaging.DlqSender}.
 *
 * <h3>Uso típico</h3>
 * <pre>{@code
 * @JmsListener(destination = "${queue.name}")
 * @ValidateOrReject(
 *     dlqDestination  = "${queue.dlq}",
 *     expectedType    = OrderEvent.class,
 *     messageIdHeader = "JMSMessageID"
 * )
 * public void onMessage(@Payload OrderEvent event,
 *                       @Headers Map<String, Object> headers) {
 *     orderService.process(event);
 * }
 * }</pre>
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface ValidateOrReject {

    /**
     * Nome da fila DLQ para onde mensagens inválidas serão encaminhadas.
     * Suporta placeholders Spring: {@code "${ibm.mq.queue.dlq}"}.
     * Se vazio ou não resolvido, a mensagem é descartada com log de aviso.
     */
    String dlqDestination() default "";

    /**
     * Tipo esperado do payload após a deserialização pelo {@code MessageConverter}.
     * O aspect verifica {@code expectedType.isInstance(payload)} antes de prosseguir.
     */
    Class<?> expectedType() default Object.class;

    /**
     * Nome do header JMS usado para extrair o {@code messageId} nos logs e na
     * {@link io.github.jmsvalidation.exception.MessageProcessingException}.
     * Padrão: {@code "JMSMessageID"}.
     */
    String messageIdHeader() default "JMSMessageID";
}
