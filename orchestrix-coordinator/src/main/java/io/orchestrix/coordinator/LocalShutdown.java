package io.orchestrix.coordinator;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

@RestController
public final class LocalShutdown {
    private final ConfigurableApplicationContext application;

    /** References the owned Spring lifecycle. @param application coordinator Spring context */
    public LocalShutdown(ConfigurableApplicationContext application) { this.application = application; }

    /** Acknowledges a token-authenticated local shutdown and closes the application asynchronously. @param token launch nonce @return action status */
    @PostMapping("/internal/shutdown")
    public ResponseEntity<Void> stop(@RequestHeader(value = "X-Orchestrix-Token", defaultValue = "") String token) {
        String expected = System.getenv("ORCHESTRIX_SHUTDOWN_TOKEN");
        if (expected == null || !MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8), token.getBytes(StandardCharsets.UTF_8)))
            return ResponseEntity.notFound().build();
        Thread.ofPlatform().name("graceful-shutdown").start(() -> {
            try { Thread.sleep(250); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            application.close();
        });
        return ResponseEntity.accepted().build();
    }
}
