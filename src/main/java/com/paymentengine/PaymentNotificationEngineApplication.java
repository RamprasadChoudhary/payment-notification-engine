package com.paymentengine;

import com.paymentengine.config.ProductionSettings;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
@ConfigurationPropertiesScan
public class PaymentNotificationEngineApplication {

    public static void main(String[] args) {
        SpringApplication application = new SpringApplication(PaymentNotificationEngineApplication.class);
        application.addInitializers(new ProductionSettings());
        application.run(args);
    }

}