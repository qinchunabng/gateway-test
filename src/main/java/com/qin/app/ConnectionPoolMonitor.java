//package com.citic.asp.app;
//
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//import org.springframework.stereotype.Component;
//import reactor.netty.resources.ConnectionProvider;
//
//import java.util.concurrent.Executors;
//import java.util.concurrent.ScheduledExecutorService;
//
//@Component
//public class ConnectionPoolMonitor {
//
//    private final Logger logger = LoggerFactory.getLogger(ConnectionPoolMonitor.class);
//
//    private final ConnectionProvider connectionProvider;
//
//    public ConnectionPoolMonitor(ConnectionProvider connectionProvider) {
//        this.connectionProvider = connectionProvider;
//        startMonitoring();
//    }
//
//    private void startMonitoring() {
//        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
//        scheduler.scheduleAtFixedRate(() -> {
//            ConnectionProvider.Metrics metrics = connectionProvider.metrics();
//            logger.warn("🔍 连接池监控 - 活跃: {}, 空闲: {}, 等待: {}, 总创建: {}, 总销毁: {}",
//                    metrics.acquiredSize(),
//                    metrics.idleSize(),
//                    metrics.pendingAcquireSize(),
//                    metrics.allocatedSize(),
//                    metrics.destroyedSize());
//
//            // 检测泄漏迹象
//            if (metrics.idleSize() == 0 && metrics.acquiredSize() == metrics.maxConnections()) {
//                logger.error("🚨 连接池泄漏风险: 所有连接都处于活跃状态！");
//                dumpActiveConnections();
//            }
//        }, 0, 30, TimeUnit.SECONDS); // 每30秒监控一次
//    }
//
//    private void dumpActiveConnections() {
//        // 这里可以添加更详细的连接诊断信息
//        logger.error("当前可能泄漏的连接信息需要更深入的JVM分析");
//    }
//}
