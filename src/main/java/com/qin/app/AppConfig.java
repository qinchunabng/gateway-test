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
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

@Configuration
public class AppConfig {

    private final Logger logger = LoggerFactory.getLogger(AppConfig.class);

    @Bean
    public RestTemplate restTemplate() {
        return new RestTemplate();
    }

    @Bean
    public RouteLocator routes(RouteLocatorBuilder builder, SafeWebClient webClient) {
        return builder.routes()
                .route("test", r -> r.path("/app/test")
                        .filters(f -> f.filter(new GatewayFilter() {
                            @Override
                            public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
                                long startTime = System.currentTimeMillis();
                                ServerHttpResponse response = exchange.getResponse();
                                return webClient.safeGet("https://www.baidu.com",
                                        (clientResponse -> {
                                            long endTime = System.currentTimeMillis();
                                           logger.info("Response Time: {} ms", (endTime - startTime));

                                            return response.writeWith(clientResponse.bodyToFlux(DataBuffer.class));
                                        }));
//                                        .onErrorResume(t -> {
//                                            logger.error("Error: {}", t);
//                                            return Mono.error(t);
//                                        })
//                                        .then(Mono.defer(() -> {
//                                            long endTime = System.currentTimeMillis();
//                                            if(endTime % 10 == 0){
//                                                throw  new RuntimeException("自定义异常");
//                                            }
//                                            logger.info("Total Time: {} ms", (endTime - startTime));
//                                            return Mono.empty();
//                                        }));

                            }
                        }))
                        .uri("http://localhost:8080"))
                .build();
    }
}
