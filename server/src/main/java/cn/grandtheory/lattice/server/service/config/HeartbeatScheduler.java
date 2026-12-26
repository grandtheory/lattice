package cn.grandtheory.lattice.server.service.config;

import cn.grandtheory.lattice.server.service.adapter.gateway.HeartbeatMonitor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class HeartbeatScheduler {
    private final HeartbeatMonitor monitor;

    public HeartbeatScheduler(HeartbeatMonitor monitor) {
        this.monitor = monitor;
    }

    @Scheduled(fixedDelayString = "${lattice.heartbeat-sweep-ms:1000}")
    public void sweep() {
        monitor.sweep();
    }
}
