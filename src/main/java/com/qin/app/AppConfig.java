package com.qin.app;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;

import java.time.Duration;

@Configuration
public class AppConfig {

    private final Logger logger = LoggerFactory.getLogger(AppConfig.class);

    @Bean
    public RestTemplate restTemplate() {
        return new RestTemplate();
    }

    @Bean
    public WebClient webClient() {
        ConnectionProvider connectionProvider = ConnectionProvider.builder("safe-pool")
                .maxConnections(5)
                .maxIdleTime(Duration.ofSeconds(30))  // 30秒空闲后强制关闭
                .maxLifeTime(Duration.ofMinutes(10))  // 10分钟生命周期
                .evictInBackground(Duration.ofSeconds(60)) // 定期清理
                .metrics(true)
                .build();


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

        return WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .build();
    }

    @Bean
    public RouteLocator routes(RouteLocatorBuilder builder, WebClient webClient) {
        return builder.routes()
                .route("test", r -> r.path("/app/test")
                        .filters(f -> f.filter(new GatewayFilter() {
                            @Override
                            public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
                                long startTime = System.currentTimeMillis();
                                ServerHttpResponse response = exchange.getResponse();
                                return webClient.get()
                                        .uri("https://www.baidu.com")
                                        .exchangeToMono(clientResponse -> {
                                            long endTime = System.currentTimeMillis();
                                           logger.info("Response Time: {} ms", (endTime - startTime));

                                            return response.writeWith(clientResponse.bodyToFlux(DataBuffer.class));
                                        });

                            }
                        }))
                        .uri("http://localhost:8080"))
                .build();
    }
}
