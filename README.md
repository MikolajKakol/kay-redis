# kay-redis

A toy Redis server written in Rust, built as a hobby project while working through the [CodeCrafters "Build Your Own Redis"](https://codecrafters.io/challenges/redis) challenge.

## Features

- **Core commands:** `PING`, `ECHO`, `SET`, `GET`, `INCR`, `TYPE`
- **Expiry:** `SET ... EX / PX / EXAT / PXAT`
- **Lists:** `LPUSH`, `RPUSH`, `LPOP`, `LRANGE`, `LLEN`, `BLPOP` (blocking)
- **Streams:** `XADD`, `XRANGE`, `XREAD` (including blocking reads)
- **Transactions:** `MULTI`, `EXEC`, `DISCARD`
- **Replication:** master/replica handshake, `REPLCONF`, `PSYNC`
- **Protocol:** full RESP (Redis Serialization Protocol) parser

## Running locally

```sh
cargo build --release
./target/release/kay-redis --port 6379
```

Optionally connect as a replica:

```sh
./target/release/kay-redis --port 6380 --replicaof "127.0.0.1 6379"
```

Then connect with any Redis client:

```sh
redis-cli -p 6379 PING
```

## License

MIT
