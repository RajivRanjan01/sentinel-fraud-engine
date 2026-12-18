package com.sentinelpay.alerts;

import java.net.ServerSocket;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.*;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.server.ResponseStatusException;
import redis.embedded.RedisServer;
import static org.junit.jupiter.api.Assertions.*;

class OtpTest {
    static RedisServer server;
    static LettuceConnectionFactory factory;
    static StringRedisTemplate redis;
    static Otp otp;

    @BeforeAll static void start() throws Exception {
        int port;
        try (var socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        server = RedisServer.newRedisServer().port(port).setting("bind 127.0.0.1")
            .setting("save \"\"").build();
        server.start();
        factory = new LettuceConnectionFactory("127.0.0.1",port);
        factory.afterPropertiesSet();
        redis = new StringRedisTemplate(factory);
        otp = new Otp(redis);
    }

    @AfterAll static void stop() throws Exception {
        if (factory != null) factory.destroy();
        if (server != null) server.stop();
    }

    String issue(String id) {
        return ((Map<?,?>)otp.issue(id)).get("demoCode").toString();
    }

    @Test void singleUse() {
        String code = issue("one");
        otp.check("one",code);
        assertThrows(ResponseStatusException.class,()->otp.check("one",code));
    }

    @Test void expired() {
        String code = issue("two");
        assertTrue(redis.getExpire("otp:two") > 170);
        redis.expire("otp:two",Duration.ZERO);
        assertThrows(ResponseStatusException.class,()->otp.check("two",code));
    }

    @Test void lockedAfterThreeFailures() {
        String code = issue("three");
        for (int i=0;i<3;i++)
            assertThrows(ResponseStatusException.class,()->otp.check("three","000000"));
        assertThrows(ResponseStatusException.class,()->otp.check("three",code));
        assertThrows(ResponseStatusException.class,()->issue("three"));
    }
}
