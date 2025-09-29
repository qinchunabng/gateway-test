package com.qin.app;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.netty.internal.shaded.reactor.pool.PoolAcquireTimeoutException;
import reactor.netty.resources.ConnectionProvider;

import java.time.Duration;
import java.util.UUID;
import java.util.function.Function;

@Component
public class SafeWebClient {

    private final Logger logger = LoggerFactory.getLogger(this.getClass().getName());

    private final ConnectionLeakDetector leakDetector;

    private volatile WebClient webClient;

    private volatile ConnectionProvider connectionProvider;

    public SafeWebClient(ConnectionLeakDetector leakDetector) {
        this.leakDetector = leakDetector;
    }

    public Mono<WebClient> getWebClient() {
        if (webClient == null) {
            synchronized (this) {
                if (webClient == null) {
                    return createNewWebClient(5);
                }
            }
        }else{
            if(leakDetector.checkConnectionLeak()){
                synchronized (this) {
                    if(leakDetector.checkConnectionLeak()){
                        return createNewWebClient(5);
                    }
                }
            }
        }
        return Mono.just(webClient);
    }

    public <V> Mono<V> safeGet(String url, Function<ClientResponse, ? extends Mono<V>> responseHandler) {
        String traceId = UUID.randomUUID().toString().substring(0, 8);

        return getWebClient()
                .flatMap(webClient -> {
                    if(webClient == null){
                        return Mono.error(new IllegalArgumentException("WebClient is null"));
                    }
                    return webClient.get()
                            .uri(url)
                            .exchangeToMono(responseHandler)
                            .doOnSubscribe(s -> {
                                logger.info("[{}] 开始请求: {}", traceId, url);
                                leakDetector.trackConnection(traceId);
                            })
                            .doOnSuccess(response -> {
                                logger.info("[{}] 请求成功: {}", traceId, url);
                                leakDetector.releaseConnection(traceId);
                            })
                            .doOnError(error -> {
                                logger.error("[{}] 请求失败: {} - {}", traceId, url, error.getMessage());
                                leakDetector.releaseConnection(traceId);
                                if (error.getCause() instanceof PoolAcquireTimeoutException) {
                                    logger.warn("[{}] 连接池获取超时, 尝试重新创建WebClient", traceId);
                                    renewWebClientWithLock(5);
                                }
                            })
                            .doFinally(signal -> {
                                logger.info("[{}] 请求结束: {} - {}", traceId, url, signal);
                                // 确保在任何情况下都释放跟踪
                                leakDetector.releaseConnection(traceId);
                            });
                });


    }

    private void renewWebClientWithLock(int maxConnections){
        synchronized (this){
            createNewWebClient(maxConnections)
                    .subscribe();
        }
    }

    private Mono<WebClient> doCreateNewWebClient(int maxConnections) {
        this.connectionProvider = ConnectionProvider.builder("safe-pool")
                .maxConnections(maxConnections)
                .maxIdleTime(Duration.ofSeconds(30))  // 30秒空闲后强制关闭
                .maxLifeTime(Duration.ofMinutes(10))  // 10分钟生命周期
                .evictInBackground(Duration.ofSeconds(60)) // 定期清理
                .metrics(true)
                .build();

        leakDetector.setMaxConnection(connectionProvider.maxConnections());

        HttpClient httpClient = HttpClient.create(connectionProvider)
                .doOnConnected(conn ->
                        logger.info("🚀 连接建立: {} -> {}",
                                conn.channel().localAddress(),
                                conn.channel().remoteAddress()))
                .doOnDisconnected(conn ->
                        logger.info("🔚 连接关闭: {}", conn.channel().id()))
                .doOnRequest((req, conn) ->
                        logger.info("📤 请求开始: {} {}", req.method(), req.uri()))
                .doOnResponse((resp, conn) ->
                        logger.info("📥 响应头到达: {}", resp.status()))
                .doOnConnected((conn) ->
                        logger.info("✅ 连接建立: {}", conn.channel().id()));
//                .wiretap("reactor.netty.http.client.HttpClient",
//                        LogLevel.DEBUG, AdvancedByteBufFormat.TEXTUAL);

        this.webClient = WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .build();
        leakDetector.reset();
        return Mono.just(webClient);
    }

    private Mono<WebClient> createNewWebClient(int maxConnections) {
        if(connectionProvider != null){
            return connectionProvider.disposeLater()
                    .then(Mono.defer(() -> doCreateNewWebClient(maxConnections)));
        }
        return doCreateNewWebClient(maxConnections);
    }
}
