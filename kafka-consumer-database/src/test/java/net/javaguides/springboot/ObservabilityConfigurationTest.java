package net.javaguides.springboot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.jmx.JmxEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.health.HealthContributorAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.health.HealthEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.jdbc.DataSourceHealthContributorAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.MetricsAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.MetricsEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.export.simple.SimpleMetricsExportAutoConfiguration;
import org.springframework.boot.actuate.health.HealthContributorRegistry;
import org.springframework.boot.actuate.jdbc.DataSourceHealthIndicator;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jmx.JmxAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import javax.management.MBeanServer;
import javax.management.MBeanServerFactory;
import javax.management.ObjectName;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class ObservabilityConfigurationTest {
    @Test
    void exposesHealthAndMetricsWithBootDatabaseAndConsumerHealth() {
        var server = MBeanServerFactory.newMBeanServer();
        new ApplicationContextRunner(() -> {
            // JMX conditions are evaluated when the configuration classes are registered.
            var context = new AnnotationConfigApplicationContext();
            new ConfigDataApplicationContextInitializer().initialize(context);
            return context;
        })
                .withBean("mbeanServer", MBeanServer.class, () -> server)
                .withBean(DataSource.class, () -> mock(DataSource.class))
                .withBean(KafkaListenerEndpointRegistry.class, () -> mock(KafkaListenerEndpointRegistry.class))
                .withUserConfiguration(KafkaConsumerHealthIndicator.class)
                .withConfiguration(AutoConfigurations.of(JmxAutoConfiguration.class,
                        EndpointAutoConfiguration.class, JmxEndpointAutoConfiguration.class,
                        HealthContributorAutoConfiguration.class, HealthEndpointAutoConfiguration.class,
                        DataSourceHealthContributorAutoConfiguration.class, MetricsAutoConfiguration.class,
                        SimpleMetricsExportAutoConfiguration.class, MetricsEndpointAutoConfiguration.class))
                .run(context -> {
                    var contributors = context.getBean(HealthContributorRegistry.class);
                    assertThat(contributors.getContributor("db")).isInstanceOf(DataSourceHealthIndicator.class);
                    assertThat(contributors.getContributor("kafkaConsumer"))
                            .isInstanceOf(KafkaConsumerHealthIndicator.class);
                    assertThat(server.queryNames(new ObjectName("org.springframework.boot:type=Endpoint,*"), null))
                            .extracting(name -> name.getKeyProperty("name"))
                            .containsExactlyInAnyOrder("Health", "Metrics");
                    assertThat(context.getEnvironment().getProperty("management.endpoints.web.exposure.exclude"))
                            .isEqualTo("*");
                    for (String property : new String[]{"show_sql", "format_sql", "use_sql_comments"}) {
                        assertThat(context.getEnvironment().getProperty("spring.jpa.properties.hibernate." + property))
                                .as(property).isEqualTo("false");
                    }
                    assertThat(context.getEnvironment().getProperty(
                            "logging.level.org.hibernate.engine.jdbc.spi.SqlExceptionHelper")).isEqualTo("OFF");
                });
    }
}
