package com.qin.app;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationStartedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Component
public class ConnectionLeakDetector {

    private final Logger logger = LoggerFactory.getLogger(ConnectionLeakDetector.class);

    private final Map<String, Long> activeConnections = new ConcurrentHashMap<>();
    private final Set<String> leakedConnections = Collections.synchronizedSet(new HashSet<>());
    private long maxConnections;

    @EventListener
    public void handleRequestStart(ApplicationStartedEvent event) {
        startLeakDetection();
    }

    private void startLeakDetection() {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(() -> {
            long currentTime = System.currentTimeMillis();
            activeConnections.entrySet().removeIf(entry -> {
                if (currentTime - entry.getValue() > 300000) { // 5分钟
                    leakedConnections.add(entry.getKey());
                    logger.error("🚨 检测到连接泄漏: {}, 活跃时间: {}秒",
                            entry.getKey(), (currentTime - entry.getValue()) / 1000);
                    return true;
                }
                return false;
            });
        }, 1, 1, TimeUnit.MINUTES);
    }

    public void trackConnection(String connectionId) {
        activeConnections.put(connectionId, System.currentTimeMillis());
    }

    public void releaseConnection(String connectionId) {
        activeConnections.remove(connectionId);
        leakedConnections.remove(connectionId);
    }

    public void setMaxConnection(long maxConnections) {
        this.maxConnections = maxConnections;
    }

    public boolean checkConnectionLeak() {
        if (maxConnections > 0 && (activeConnections.size() >= maxConnections
            || leakedConnections.size() > maxConnections)) {
            logger.error("🚨 连接数超过最大限制: {}, 当前活跃连接数: {}",
                    maxConnections, activeConnections.size());
            return true;
        }
        return false;
    }

    public void reset(){
        activeConnections.clear();
        leakedConnections.clear();
    }
}
