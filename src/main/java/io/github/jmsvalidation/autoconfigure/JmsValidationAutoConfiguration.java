package io.github.jmsvalidation.autoconfigure;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.jms.support.converter.MappingJackson2MessageConverter;
import org.springframework.jms.support.converter.MessageConverter;
import org.springframework.jms.support.converter.MessageType;
import org.springframework.lang.NonNull;
import org.springframework.retry.annotation.EnableRetry;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.jmsvalidation.aspect.ValidateOrRejectAspect;
import io.github.jmsvalidation.messaging.DlqSender;
import jakarta.jms.ConnectionFactory;

/**
 * Auto-configuration do starter {@code jms-validation-spring-boot-starter}.
 *
 * <p>Registrada via
 * {@code META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports}
 * (Spring Boot 3.x). Os beans são condicionais — o projeto consumidor pode
 * sobrescrever qualquer um deles declarando seu próprio bean do mesmo tipo.
 *
 * <h3>Beans registrados</h3>
 * <ul>
 *   <li>{@code jmsValidationDlqTemplate} — {@link JmsTemplate} dedicado ao envio
 *       para DLQ, com {@code sessionTransacted = true}. Usa o mesmo
 *       {@link ConnectionFactory} do listener container, permitindo que o Spring
 *       detecte a sessão JMS vinculada à thread via
 *       {@code TransactionSynchronizationManager} e inclua o send na mesma
 *       transação do listener.</li>
 *   <li>{@link DlqSender} — usa {@code jmsValidationDlqTemplate}. Substitua
 *       declarando um {@code DlqSender} próprio para customizar retry.</li>
 *   <li>{@link ValidateOrRejectAspect} — {@code @ConditionalOnMissingBean}.</li>
 *   <li>{@code jmsValidationMessageConverter} —
 *       {@code @ConditionalOnMissingBean(MessageConverter.class)}: não criado se
 *       o projeto já declarar um {@code MessageConverter}.</li>
 * </ul>
 *
 * <h3>Requisito de transação no projeto consumidor</h3>
 * <p>Para que o send à DLQ seja atômico com o consumo da mensagem original, o
 * projeto consumidor deve configurar um {@code JmsTransactionManager} usando o
 * mesmo {@link ConnectionFactory} do listener container:
 * <pre>{@code
 * @Bean
 * public JmsTransactionManager jmsTransactionManager(ConnectionFactory cf) {
 *     return new JmsTransactionManager(cf);
 * }
 *
 * factory.setSessionTransacted(true);
 * factory.setTransactionManager(jmsTransactionManager);
 * }</pre>
 * Sem isso, o {@code jmsValidationDlqTemplate} opera em sessão independente e
 * o send à DLQ não é revertido em caso de rollback do listener.
 *
 * <h3>Desabilitando o starter</h3>
 * <pre>{@code
 * # application.yml
 * jms.validation.enabled: false
 * }</pre>
 */
@AutoConfiguration
@ConditionalOnClass({ JmsTemplate.class, ConnectionFactory.class })
@ConditionalOnProperty(name = "jms.validation.enabled", havingValue = "true", matchIfMissing = true)
@EnableAspectJAutoProxy
@EnableRetry
public class JmsValidationAutoConfiguration {

    /**
     * {@link JmsTemplate} dedicado ao envio para DLQ.
     *
     * <p>{@code sessionTransacted = true} garante que, quando o projeto consumidor
     * tiver um {@code JmsTransactionManager} ativo, este template detecta a sessão
     * JMS vinculada à thread e participa da mesma transação do listener.
     *
     * <p>O nome de qualificador {@code "jmsValidationDlqTemplate"} evita conflito
     * com o {@code JmsTemplate} primário do projeto consumidor. Declare um bean
     * com o mesmo nome para sobrescrever.
     */
    @Bean("jmsValidationDlqTemplate")
    @ConditionalOnMissingBean(name = "jmsValidationDlqTemplate")
    public JmsTemplate jmsValidationDlqTemplate(@NonNull ConnectionFactory connectionFactory,
                                                 @NonNull MessageConverter messageConverter) {
        JmsTemplate template = new JmsTemplate(connectionFactory);
        template.setSessionTransacted(true);
        template.setMessageConverter(messageConverter);
        return template;
    }

    /**
     * {@link MessageConverter} padrão baseado em Jackson.
     * Não registrado se o projeto consumidor já declarar um {@code MessageConverter}.
     */
    @Bean("jmsValidationMessageConverter")
    @ConditionalOnMissingBean(MessageConverter.class)
    public MessageConverter jmsValidationMessageConverter(@NonNull ObjectMapper objectMapper) {
        MappingJackson2MessageConverter converter = new MappingJackson2MessageConverter();
        converter.setTargetType(MessageType.TEXT);
        converter.setTypeIdPropertyName("_type");
        converter.setObjectMapper(objectMapper);
        return converter;
    }

    /**
     * {@link DlqSender} com retry exponencial padrão, usando o template
     * transacional dedicado {@code jmsValidationDlqTemplate}.
     * Substitua declarando um {@code DlqSender} próprio no projeto consumidor.
     */
    @Bean
    @ConditionalOnMissingBean
    public DlqSender dlqSender(
            @Qualifier("jmsValidationDlqTemplate") JmsTemplate dlqTemplate,
            ObjectMapper objectMapper) {
        return new DlqSender(dlqTemplate, objectMapper);
    }

    /**
     * Aspect que intercepta {@code @ValidateOrReject}.
     * Substitua declarando um {@code ValidateOrRejectAspect} próprio.
     */
    @Bean
    @ConditionalOnMissingBean
    public ValidateOrRejectAspect validateOrRejectAspect(DlqSender dlqSender,
            org.springframework.core.env.Environment env) {
        return new ValidateOrRejectAspect(dlqSender, env);
    }
}
