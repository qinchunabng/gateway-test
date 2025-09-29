package com.qin;


import org.junit.jupiter.api.RepeatedTest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.web.client.RestTemplate;


@SpringBootTest(
        classes = GatewayApp.class,
        webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT
)
public class AppTest {

    @Autowired
    private RestTemplate restTemplate;

    @RepeatedTest(1000)
    public void contextLoads() throws Exception {
        String result = restTemplate.getForObject("http://localhost:8081/app/test", String.class);
        System.out.println(result);
    }
}
