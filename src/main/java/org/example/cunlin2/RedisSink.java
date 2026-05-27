package org.example.entity;

import org.example.cunlin2.ProductAvgPrice;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * @Title: RedisSink
 * @Author yuxiang
 * @Date 2026/3/29 20:21
 * @description: 这里是富函数
 */
public class RedisSink extends RichSinkFunction<ProductAvgPrice> {
    private final String host;
    private final int port;
    private final int database;
    private transient JedisPool jedisPool;

    public RedisSink(String host, int port, int database) {
        this.host = host;
        this.port = port;
        this.database = database;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(10);
        jedisPool = new JedisPool(poolConfig, host, port);
    }

    @Override
    public void invoke(ProductAvgPrice value, Context context) throws Exception {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.select(database);
            jedis.hset("product_avg_price", String.valueOf(value.productId), String.valueOf(value.avgPrice));
        }
    }

    @Override
    public void close() throws Exception {
        if (jedisPool != null) {
            jedisPool.close();
        }
    }
}