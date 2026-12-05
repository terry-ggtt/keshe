package io.orchestrix.coordinator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(Settings.class)
public class CoordinatorApplication {
    /** Starts the Coordinator control plane. @param args Spring command-line settings */
    public static void main(String[] args) { SpringApplication.run(CoordinatorApplication.class, args); }
}
