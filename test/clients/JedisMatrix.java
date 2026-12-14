import java.io.InputStream;
import java.util.Arrays;
import java.util.Properties;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.Transaction;

// JDK 11+ 的单文件源码模式。使用本机提供的 Jedis 5.x 及其运行时依赖。
class JedisMatrix {
    private static void check(boolean condition) {
        if (!condition) throw new IllegalStateException("unexpected response");
    }

    private static String version() throws Exception {
        try (InputStream in = Jedis.class.getResourceAsStream("/META-INF/maven/redis.clients/jedis/pom.properties")) {
            if (in == null) return Jedis.class.getPackage().getImplementationVersion();
            Properties props = new Properties();
            props.load(in);
            return props.getProperty("version");
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("P1 version " + version());
        if ("probe".equals(System.getenv("P1_MODE"))) return;

        String key = System.getenv("P1_KEY");
        HostAndPort address = new HostAndPort("127.0.0.1", Integer.parseInt(System.getenv("P1_PORT")));
        DefaultJedisClientConfig config = DefaultJedisClientConfig.builder()
                .user(System.getenv("P1_USER")).password(System.getenv("P1_PASSWORD"))
                .database(Integer.parseInt(System.getenv("P1_DB")))
                .timeoutMillis(Integer.parseInt(System.getenv("P1_TIMEOUT")) * 1000).build();
        try (JedisPool pool = new JedisPool(new JedisPoolConfig(), address, config)) {
            long first;
            try (Jedis client = pool.getResource()) {
                first = client.clientId();
                check(first > 0 && "PONG".equals(client.ping()) && "40".equals(client.get(key)));
                System.out.println("P1 handshake");

                try (Pipeline pipe = client.pipelined()) {
                    pipe.incr(key);
                    pipe.get(key);
                    pipe.get(key + ":missing");
                    check(Arrays.asList(41L, "41", null).equals(pipe.syncAndReturnAll()));
                }
                System.out.println("P1 pipeline");

                try (Transaction tx = client.multi()) {
                    tx.incr(key);
                    tx.get(key);
                    check(Arrays.asList(42L, "42").equals(tx.exec()));
                }
                check("42".equals(client.get(key)));
                System.out.println("P1 transaction");
            }
            // 丢弃已归还的物理连接，保留同一个池及其认证、选库配置。
            pool.clear();
            try (Jedis client = pool.getResource()) {
                long second = client.clientId();
                check(second > 0 && second != first && "42".equals(client.get(key)));
                System.out.println("P1 reconnect");
            }
        }
    }
}
