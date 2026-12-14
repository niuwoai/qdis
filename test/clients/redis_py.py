"""redis-py 5+，使用 RESP3 和客户端自带的连接池、流水线与事务。"""

import os
from importlib.metadata import version

try:
    import redis
except ModuleNotFoundError as exc:
    if exc.name != "redis":
        raise
    print("P1 unavailable")
    raise SystemExit(0) from None


def check(condition: bool) -> None:
    if not condition:
        raise AssertionError("unexpected response")


def run() -> None:
    env = os.environ
    print("P1 version", version("redis"), flush=True)
    if env["P1_MODE"] == "probe":
        return
    key = env["P1_KEY"]
    timeout = int(env["P1_TIMEOUT"])
    with redis.Redis(
        host="127.0.0.1", port=int(env["P1_PORT"]), username=env["P1_USER"],
        password=env["P1_PASSWORD"], db=int(env["P1_DB"]), protocol=3,
        decode_responses=True, socket_timeout=timeout, socket_connect_timeout=timeout,
        max_connections=1,
    ) as client:
        first = client.client_id()
        check(first > 0 and client.ping() and client.get(key) == "40")
        print("P1 handshake", flush=True)

        with client.pipeline(transaction=False) as pipe:
            check(pipe.incr(key).get(key).get(key + ":missing").execute() == [41, "41", None])
        print("P1 pipeline", flush=True)

        with client.pipeline(transaction=True) as tx:
            check(tx.incr(key).get(key).execute() == [42, "42"])
        check(client.get(key) == "42")
        print("P1 transaction", flush=True)

        client.connection_pool.disconnect()
        second = client.client_id()
        check(second > 0 and second != first and client.get(key) == "42")
        print("P1 reconnect", flush=True)


if __name__ == "__main__":
    run()
