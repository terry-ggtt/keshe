package io.orchestrix.coordinator;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("orchestrix")
public record Settings(String ipcHost, int ipcPort, String workerJar, String javaExecutable,
                       int workers, int resourceNodes, int slots, long heartbeat, long heartbeatTimeout,
                       long lease, int maxPayload, int maxRestarts, long restartDelay, String logs, String websocket, boolean autostart) {
    public Settings {
        if (workers < 3 || workers > 32 || resourceNodes < 2 || resourceNodes > 26 || slots < 1 || slots > 32
                || heartbeat < 100 || heartbeatTimeout < 2 * heartbeat || lease < 2000 || maxPayload < 1024
                || maxPayload > 8 * 1024 * 1024 || maxRestarts < 0 || restartDelay < 100)
            throw new IllegalArgumentException("Invalid Orchestrix node or IPC configuration");
    }
}
