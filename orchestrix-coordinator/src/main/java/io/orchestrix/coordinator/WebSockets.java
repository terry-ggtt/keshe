package io.orchestrix.coordinator;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.*;

@Configuration
@EnableWebSocket
public class WebSockets implements WebSocketConfigurer {
    private final EventStream stream;
    private final Settings settings;

    /** Wires Spring's WebSocket adapter. @param stream event publisher @param settings application configuration */
    public WebSockets(EventStream stream, Settings settings) { this.stream = stream; this.settings = settings; }

    @Override public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(stream, settings.websocket());
    }
}
