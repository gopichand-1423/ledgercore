package com.ledgercore.idempotency;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

/** The Redis side of the state machine. Each method is one atomic Redis operation. */
@Component
@EnableConfigurationProperties(IdempotencyProperties.class)
class IdempotencyStore {

    static final String PREFIX = "ledgercore:idempotency:";

    /** Returns the existing record, or stores the claim and returns nil. */
    private static final RedisScript<String> CLAIM = new DefaultRedisScript<>("""
            local existing = redis.call('GET', KEYS[1])
            if existing then
              return existing
            end
            redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
            return false
            """, String.class);

    /** Deletes only our own claim, never one that replaced it after it expired. */
    private static final RedisScript<Long> RELEASE = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) == ARGV[1] then
              return redis.call('DEL', KEYS[1])
            end
            return 0
            """, Long.class);

    private final StringRedisTemplate redis;
    private final Duration lockTtl;
    private final Duration completedTtl;

    IdempotencyStore(StringRedisTemplate redis, IdempotencyProperties properties) {
        this.redis = redis;
        this.lockTtl = properties.lockTtl();
        this.completedTtl = properties.completedTtl();
    }

    Optional<String> claim(String key, String claim) {
        return Optional.ofNullable(redis.execute(CLAIM, List.of(PREFIX + key), claim,
                Long.toString(lockTtl.toMillis())));
    }

    /** Overwrites unconditionally: the caller has committed, so its result is the truth. */
    void complete(String key, String record) {
        redis.opsForValue().set(PREFIX + key, record, completedTtl);
    }

    void release(String key, String claim) {
        redis.execute(RELEASE, List.of(PREFIX + key), claim);
    }
}
