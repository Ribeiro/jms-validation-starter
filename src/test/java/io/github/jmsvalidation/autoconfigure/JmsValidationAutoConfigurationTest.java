package io.github.jmsvalidation.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.jms.support.converter.MessageConverter;
import org.springframework.lang.NonNull;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.jmsvalidation.aspect.ValidateOrRejectAspect;
import io.github.jmsvalidation.messaging.DlqSender;
import jakarta.jms.ConnectionFactory;

/**
 * Testes de integração da {@link JmsValidationAutoConfiguration}.
 *
 * <p>Usa {@link ApplicationContextRunner} — contexto Spring leve que não sobe
 * um servidor web nem conecta a infraestrutura real. Permite testar os
 * condicionais ({@code @ConditionalOnMissingBean}, {@code @ConditionalOnProperty},
 * {@code @ConditionalOnClass}) sem dependências externas.
 */
@DisplayName("JmsValidationAutoConfiguration")
class JmsValidationAutoConfigurationTest {

    /**
     * Contexto base com os mocks mínimos que a auto-configuration exige:
     * {@link ConnectionFactory}, {@link JmsTemplate} e {@link ObjectMapper}.
     */
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(JmsValidationAutoConfiguration.class))
            .withUserConfiguration(MinimalInfrastructureConfig.class);

    // =========================================================================
    // Registro padrão de beans
    // =========================================================================

    @Nested
    @DisplayName("Registro padrão de beans")
    class DefaultBeanRegistration {

        @Test
        @DisplayName("deve registrar DlqSender, ValidateOrRejectAspect e jmsValidationDlqTemplate")
        void shouldRegisterAllDefaultBeans() {
            contextRunner.run(ctx -> {
                assertThat(ctx).hasSingleBean(DlqSender.class);
                assertThat(ctx).hasSingleBean(ValidateOrRejectAspect.class);
                assertThat(ctx).hasBean("jmsValidationDlqTemplate");
            });
        }

        @Test
        @DisplayName("deve registrar MessageConverter quando não há nenhum declarado")
        void shouldRegisterDefaultMessageConverterWhenMissing() {
            contextRunner.run(ctx ->
                    assertThat(ctx).hasBean("jmsValidationMessageConverter"));
        }

        @Test
        @DisplayName("jmsValidationDlqTemplate deve ter sessionTransacted=true")
        void dlqTemplateShouldBeTransacted() {
            contextRunner.run(ctx -> {
                JmsTemplate dlqTemplate = ctx.getBean("jmsValidationDlqTemplate", JmsTemplate.class);
                assertThat(dlqTemplate.isSessionTransacted()).isTrue();
            });
        }
    }

    // =========================================================================
    // @ConditionalOnMissingBean — beans do consumidor têm precedência
    // =========================================================================

    @Nested
    @DisplayName("@ConditionalOnMissingBean — beans do consumidor têm precedência")
    class ConditionalOnMissingBean {

        @Test
        @DisplayName("não deve registrar DlqSender quando consumidor já declarou um")
        void shouldNotRegisterDlqSenderWhenAlreadyPresent() {
            contextRunner
                    .withUserConfiguration(CustomDlqSenderConfig.class)
                    .run(ctx -> {
                        assertThat(ctx).hasSingleBean(DlqSender.class);
                        assertThat(ctx.getBean(DlqSender.class))
                                .isSameAs(ctx.getBean("customDlqSender"));
                    });
        }

        @Test
        @DisplayName("não deve registrar MessageConverter quando consumidor já declarou um")
        void shouldNotRegisterMessageConverterWhenAlreadyPresent() {
            contextRunner
                    .withUserConfiguration(CustomMessageConverterConfig.class)
                    .run(ctx -> {
                        assertThat(ctx).hasSingleBean(MessageConverter.class);
                        assertThat(ctx.getBean(MessageConverter.class))
                                .isSameAs(ctx.getBean("customConverter"));
                    });
        }

        @Test
        @DisplayName("não deve registrar jmsValidationDlqTemplate quando consumidor já declarou um")
        void shouldNotRegisterDlqTemplateWhenAlreadyPresent() {
            contextRunner
                    .withUserConfiguration(CustomDlqTemplateConfig.class)
                    .run(ctx -> {
                        assertThat(ctx).hasBean("jmsValidationDlqTemplate");
                        JmsTemplate template = ctx.getBean("jmsValidationDlqTemplate", JmsTemplate.class);
                        // defaultDestinationName é exclusivo da config do consumidor —
                        // confirma que é o bean do consumidor, não o do starter.
                        assertThat(template.getDefaultDestinationName()).isEqualTo("CUSTOM.DLQ");
                    });
        }
    }

    // =========================================================================
    // @ConditionalOnProperty — starter desabilitável
    // =========================================================================

    @Nested
    @DisplayName("@ConditionalOnProperty — starter pode ser desabilitado")
    class ConditionalOnProperty {

        @Test
        @DisplayName("não deve registrar nenhum bean quando jms.validation.enabled=false")
        void shouldNotRegisterBeansWhenDisabled() {
            contextRunner
                    .withPropertyValues("jms.validation.enabled=false")
                    .run(ctx -> {
                        assertThat(ctx).doesNotHaveBean(DlqSender.class);
                        assertThat(ctx).doesNotHaveBean(ValidateOrRejectAspect.class);
                    });
        }

        @Test
        @DisplayName("deve registrar beans quando jms.validation.enabled=true")
        void shouldRegisterBeansWhenExplicitlyEnabled() {
            contextRunner
                    .withPropertyValues("jms.validation.enabled=true")
                    .run(ctx -> {
                        assertThat(ctx).hasSingleBean(DlqSender.class);
                        assertThat(ctx).hasSingleBean(ValidateOrRejectAspect.class);
                    });
        }

        @Test
        @DisplayName("deve registrar beans quando jms.validation.enabled não está definido (default)")
        void shouldRegisterBeansByDefault() {
            contextRunner.run(ctx -> {
                assertThat(ctx).hasSingleBean(DlqSender.class);
                assertThat(ctx).hasSingleBean(ValidateOrRejectAspect.class);
            });
        }
    }

    // =========================================================================
    // @ConditionalOnClass — starter não ativa sem JmsTemplate no classpath
    // =========================================================================

    @Nested
    @DisplayName("@ConditionalOnClass — inativo sem JmsTemplate no classpath")
    class ConditionalOnClass {

        @Test
        @DisplayName("não deve ativar auto-configuration quando JmsTemplate não está no classpath")
        void shouldNotActivateWhenJmsTemplateIsMissing() {
            contextRunner
                    .withClassLoader(new FilteredClassLoader(JmsTemplate.class))
                    .run(ctx -> {
                        assertThat(ctx).doesNotHaveBean(DlqSender.class);
                        assertThat(ctx).doesNotHaveBean(ValidateOrRejectAspect.class);
                    });
        }
    }

    // =========================================================================
    // Configurações auxiliares de teste
    // =========================================================================

    @Configuration
    static class MinimalInfrastructureConfig {

        @Bean
        public ConnectionFactory connectionFactory() {
            return org.mockito.Mockito.mock(ConnectionFactory.class);
        }

        @Bean
        public JmsTemplate jmsTemplate(@NonNull ConnectionFactory connectionFactory) {
            return new JmsTemplate(connectionFactory);
        }

        @Bean
        public ObjectMapper objectMapper() {
            return new ObjectMapper();
        }
    }

    @Configuration
    static class CustomDlqSenderConfig {

        @Bean("customDlqSender")
        public DlqSender customDlqSender(
                @Qualifier("jmsTemplate") JmsTemplate jmsTemplate,
                ObjectMapper objectMapper) {
            return new DlqSender(jmsTemplate, objectMapper);
        }
    }

    @Configuration
    static class CustomMessageConverterConfig {

        @Bean("customConverter")
        public MessageConverter customConverter() {
            return org.mockito.Mockito.mock(MessageConverter.class);
        }
    }

    @Configuration
    static class CustomDlqTemplateConfig {

        @Bean("jmsValidationDlqTemplate")
        public JmsTemplate customDlqTemplate(@NonNull ConnectionFactory connectionFactory) {
            JmsTemplate t = new JmsTemplate(connectionFactory);
            t.setSessionTransacted(true);
            t.setDefaultDestinationName("CUSTOM.DLQ"); // exclusivo desta config — usado na asserção do teste
            return t;
        }
    }
}