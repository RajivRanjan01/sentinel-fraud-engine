package com.sentinelpay.alerts;

import java.security.SecureRandom;
import java.util.*;
import java.time.Duration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import static org.springframework.http.HttpStatus.*;

@Service
class Otp {
    private final StringRedisTemplate redis;
    private final SecureRandom random=new SecureRandom();
    private static final DefaultRedisScript<Long> VERIFY=new DefaultRedisScript<>("""
        local value=redis.call('GET',KEYS[1])
        if not value or value=='locked' then return 0 end
        if string.sub(value,1,6)==ARGV[1] then
          redis.call('DEL',KEYS[1])
          return 1
        end
        local remaining=tonumber(string.sub(value,7))-1
        local nextValue=remaining==0 and 'locked' or string.sub(value,1,6)..remaining
        redis.call('PSETEX',KEYS[1],math.max(1,redis.call('PTTL',KEYS[1])),nextValue)
        return 0
        """,Long.class);

    Otp(StringRedisTemplate redis) { this.redis=redis; }

    Object issue(String id) {
        String code=Integer.toString(100000+random.nextInt(900000));
        if (!Boolean.TRUE.equals(redis.opsForValue().setIfAbsent("otp:"+id,code+"3",Duration.ofMinutes(3))))
            throw new ResponseStatusException(TOO_MANY_REQUESTS);
        return Map.of("demoCode",code);
    }

    void check(String id,String code) {
        if (!Long.valueOf(1).equals(redis.execute(VERIFY,List.of("otp:"+id),code)))
            throw new ResponseStatusException(FORBIDDEN);
    }
}
