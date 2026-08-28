# Locking-Center Rust Client

The Rust connector for [Locking-Center](https://github.com/freakmaxi/locking-center), a mutex point that synchronizes
access to shared resources between different services. Lock a key before you touch the resource, do the work, unlock the
key. Only one caller holds a given key at a time, the rest queue up and are served in order.

- [Locking-Center Server](https://github.com/freakmaxi/locking-center)

## Installation

```shell
cargo add locking-center-client
```

Or add it to your `Cargo.toml` directly:

```toml
[dependencies]
locking-center-client = "0.1"
```

The crate has no dependencies beyond `std`.

## Quick start

```rust
use locking_center_client::LockingCenter;

fn main() {
    let m = LockingCenter::new("localhost:22119").expect("locking-center unreachable");

    m.lock("locking-key");
    println!("Hello from the locked area!");
    m.unlock("locking-key");
}
```

## Connecting

```rust
// simplest form
let m = LockingCenter::new("localhost:22119")?;

// with a source address, which identifies this owner for crash recovery, see below
let m = LockingCenter::with_source("localhost:22119", "10.0.0.4")?;
```

The constructor dials the server once to make sure it is reachable and returns an `io::Error` if it is not. The
returned value is `Send + Sync`, cheap to `clone`, and safe to keep and share across threads (wrap it in an `Arc` or
clone it per thread); every call opens its own short-lived connection.

## API

| Method | Blocks | Description |
| --- | --- | --- |
| `lock(key)` | yes | Acquires the key, waiting in the queue until it is free |
| `try_lock(key) -> bool` | no | Acquires the key only if it is free right now, returns whether it did |
| `unlock(key)` | no | Releases the key |
| `wait(key)` | yes | Waits for the key to be free, then releases it again without holding it |
| `reset_by_key(key)` | no | Force releases a key, whoever holds it (crash recovery) |
| `reset_by_source(source)` | no | Force releases everything a given owner held (crash recovery) |

### Locking

`lock` blocks until the key is free, then takes it. It keeps trying through connection failures, so it returns only
once the key is held.

```rust
m.lock("orders/batch-7");
// ... exclusive work ...
m.unlock("orders/batch-7");
```

There is no guard type: the lock lives on the server and is not tied to the client object or the TCP connection, so
dropping a value cannot release it. Pair every `lock` with an `unlock` explicitly, on every path out of the critical
section.

### Try locking

`try_lock` is the non-blocking form. It takes the key only if it is free at that moment and returns immediately, so you
decide what to do when somebody else holds it.

```rust
if m.try_lock("orders/batch-7") {
    // ... exclusive work ...
    m.unlock("orders/batch-7");
} else {
    // someone else holds it, skip, retry later, or do something else
}
```

`try_lock` returns `false` when the key is held by another owner **and** when the server cannot be reached, so a
`false` means only "you did not get the lock". If you need to tell the two apart, check reachability separately.

### Waiting

`wait` blocks until the key is free and then releases it immediately, without holding it. Use it to pause until whoever
holds the key is done.

```rust
m.wait("migration-done"); // returns once the key is free
```

## Crash recovery: reset

A lock is not tied to its TCP connection, so a client that crashes while holding a key leaves that key locked. Nothing
releases it automatically. Reset is how an operator or a supervisor clears such a stuck lock.

```rust
m.reset_by_key("orders/batch-7");       // release this key, whoever holds it

m.reset_by_source(Some("10.0.0.9"));    // release everything 10.0.0.9 held
```

`reset_by_source` matches on the **source address**. Pass the source when you construct the client (`with_source`) so
that each owner is identifiable; on Kubernetes, pass the pod IP. A `None` source lets the server fall back to the
connection's peer address.

## Keys

A key must be **between 1 and 127 bytes**, counted in UTF-8 bytes (`str::len`), not characters; `"café-ключ"` is 9
characters but 14 bytes. An empty or over-long key is a programming error, so the client **panics** right away instead
of hanging in the retry loop. The same limit applies to a source address: `with_source` returns an
`io::ErrorKind::InvalidInput` error and `reset_by_source` panics. Keep keys within that range, they are arbitrary bytes
otherwise.

## Behaviour to know

- **`lock`, `unlock` and the resets keep retrying until they succeed.** They do not return an error; a server that is
down just means the call keeps trying (with a short delay between attempts). Run a call on your own thread with a
timeout if you need to give up.
- **Do not put a read timeout on the connection for `lock`.** The server holds the connection open for as long as the
key is held by its current owner, which is unbounded. The client already accounts for this.
- **Every call is one short-lived TCP connection.** There is no pool to manage and nothing to close.
- **The client is safe for concurrent use** from many threads; it is `Send + Sync` and `Clone`.

## Development

```shell
cargo build
cargo test --lib                       # unit tests: packet encoding, validation
LOCKD_SERVER=/path/to/lockd-server cargo test --test integration
```

The integration tests start a real server on `127.0.0.1:29200` (override with `LOCKD_PORT`; the server also opens
PORT+1 and PORT+2) and kill it when they finish.

### Getting a server for the tests

The integration tests start a real server themselves. Build it from the
[server repository](https://github.com/freakmaxi/locking-center) and point `LOCKD_SERVER` at it;

```shell
go build -o lockd-server ./mutex
LOCKD_SERVER=/path/to/lockd-server cargo test
```

Without `LOCKD_SERVER` the integration tests return early and pass, printing a skip message (Rust captures test
output, so run `cargo test -- --nocapture` to see it); the unit tests always run. `LOCKD_PORT`
(default `29200`) picks the port the test server binds; it also takes the two ports above it.

## License

[Apache License 2.0](LICENSE). The Locking-Center server itself is licensed separately under the GPL-3.0; the
clients are permissive so they can be embedded in any service.
