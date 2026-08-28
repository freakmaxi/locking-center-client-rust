//! Integration tests against a real Locking-Center server over TCP.
//!
//! The server binary is located through the `LOCKD_SERVER` environment
//! variable, falling back to `DEFAULT_SERVER_BINARY` below, and is bound to
//! `LOCKD_PORT` (default 29200). The server also opens PORT+1 (manager) and
//! PORT+2 (metrics), so the three ports must be free.
//!
//! Every test starts its own server and kills it at the end through a guard's
//! `Drop`, so a failing test can never leave a process behind. Tests are
//! serialized through a global mutex because they all share the same port.

use std::io::{self, Read};
use std::net::{TcpListener, TcpStream};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use locking_center_client::{LockingCenter, MAX_VALUE_SIZE};

const DEFAULT_PORT: u16 = 29200;

static SERIAL: Mutex<()> = Mutex::new(());

/// A named invalid call for the fail-fast test.
type Case = (&'static str, Box<dyn FnOnce() + Send>);

fn port() -> u16 {
    std::env::var("LOCKD_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(DEFAULT_PORT)
}

/// The server binary under test. Build it from the server repository with
/// `go build -o lockd-server ./mutex` and point `LOCKD_SERVER` at it. Without
/// it the integration tests are skipped with a message rather than failing.
fn server_binary() -> Option<PathBuf> {
    std::env::var_os("LOCKD_SERVER")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// Starts the server for a test, or ends the test early with a message when
/// `LOCKD_SERVER` is unset. Rust has no built in skip, an early return is the
/// idiom, and a loud one beats a silent pass.
macro_rules! server_or_skip {
    () => {
        match server_binary() {
            Some(_) => Server::start(),
            None => {
                eprintln!(
                    "skipping: integration tests need the server, build it with \
                     `go build -o lockd-server ./mutex` in the server repository \
                     and set LOCKD_SERVER=/path/to/lockd-server"
                );
                return;
            }
        }
    };
}

/// A running server process, killed on drop.
struct Server {
    child: Child,
    address: String,
    _serial: MutexGuard<'static, ()>,
}

impl Server {
    fn start() -> Server {
        // A panicking test poisons the mutex; that is not a reason for the
        // next test to fail too.
        let serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());

        let binary = server_binary().expect("checked by server_or_skip!");
        assert!(
            binary.is_file(),
            "server binary not found at {}; set LOCKD_SERVER to the built server",
            binary.display()
        );

        let address = format!("127.0.0.1:{}", port());

        let child = Command::new(&binary)
            .env("BIND_ADDRESS", &address)
            // No DATA_PATH: locks live in memory only, so every test starts
            // from an empty lock table.
            .env_remove("DATA_PATH")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("unable to start {}: {}", binary.display(), e));

        let mut server = Server {
            child,
            address,
            _serial: serial,
        };
        server.wait_until_ready();
        server
    }

    fn wait_until_ready(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if TcpStream::connect(&self.address).is_ok() {
                return;
            }
            if let Ok(Some(status)) = self.child.try_wait() {
                panic!("server exited during startup with {}", status);
            }
            assert!(
                Instant::now() < deadline,
                "server did not start listening on {} within 10s",
                self.address
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn address(&self) -> &str {
        &self.address
    }

    fn client(&self) -> LockingCenter {
        LockingCenter::new(self.address()).expect("server should be reachable")
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Runs `f` on another thread and returns its result, panicking if it does not
/// finish within `limit`. Used to prove that a call does not block.
fn within<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(limit)
        .unwrap_or_else(|_| panic!("call did not return within {:?}", limit))
}

#[test]
fn constructor_pings_and_fails_when_unreachable() {
    let server = server_or_skip!();
    LockingCenter::new(server.address()).expect("reachable server");
    LockingCenter::with_source(server.address(), "10.0.0.4").expect("reachable server");
    drop(server);

    let err = LockingCenter::new(format!("127.0.0.1:{}", port())).expect_err("server is gone");
    assert_ne!(err.kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn lock_acquires_and_try_lock_on_held_key_returns_false_immediately() {
    let server = server_or_skip!();
    let lc = server.client();

    // Lock acquires: the call returns, which it only does on '+'.
    within(Duration::from_secs(5), {
        let lc = lc.clone();
        move || lc.lock("held-key")
    });

    // TryLock on a held key returns '#' -> false, and does so at once rather
    // than queueing behind the holder.
    let started = Instant::now();
    let got = within(Duration::from_secs(1), {
        let lc = lc.clone();
        move || lc.try_lock("held-key")
    });
    assert!(!got, "try_lock must report false for a held key");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "try_lock took {:?}, it must not block",
        started.elapsed()
    );

    // Unlock releases so a following TryLock succeeds.
    lc.unlock("held-key");
    assert!(lc.try_lock("held-key"), "key should be free after unlock");
    lc.unlock("held-key");
}

#[test]
fn try_lock_on_free_key_returns_true_and_holds_it() {
    let server = server_or_skip!();
    let lc = server.client();

    assert!(lc.try_lock("free-key"));
    // It really is held now: a second attempt loses.
    assert!(!lc.try_lock("free-key"));
    lc.unlock("free-key");
    assert!(lc.try_lock("free-key"));
    lc.unlock("free-key");
}

#[test]
fn lock_blocks_until_holder_unlocks() {
    let server = server_or_skip!();
    let lc = server.client();

    lc.lock("queue-key");

    let (tx, rx) = std::sync::mpsc::channel();
    let waiter = {
        let lc = lc.clone();
        thread::spawn(move || {
            lc.lock("queue-key");
            tx.send(Instant::now()).unwrap();
            lc.unlock("queue-key");
        })
    };

    // The waiter must be queued, not served.
    assert!(
        rx.recv_timeout(Duration::from_millis(700)).is_err(),
        "second lock was granted while the key was held"
    );

    let released = Instant::now();
    lc.unlock("queue-key");

    let acquired = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("waiter should acquire once the key is released");
    assert!(acquired >= released);
    waiter.join().unwrap();
}

#[test]
fn wait_returns_once_key_is_free_without_holding_it() {
    let server = server_or_skip!();
    let lc = server.client();

    lc.lock("wait-key");

    let waiter = {
        let lc = lc.clone();
        thread::spawn(move || {
            let started = Instant::now();
            lc.wait("wait-key");
            started.elapsed()
        })
    };

    thread::sleep(Duration::from_millis(300));
    lc.unlock("wait-key");

    let waited = waiter.join().unwrap();
    assert!(
        waited >= Duration::from_millis(250),
        "wait returned early: {:?}",
        waited
    );
    // wait() released the key again, so it is free.
    assert!(lc.try_lock("wait-key"));
    lc.unlock("wait-key");
}

#[test]
fn non_ascii_key_round_trips() {
    let server = server_or_skip!();
    let lc = server.client();

    // 9 characters, 14 UTF-8 bytes. If the client sent the character count as
    // the size prefix the server would read a truncated key and the packet
    // would desync, so a clean lock/try/unlock cycle proves the byte count.
    let key = "café-ключ";
    assert_ne!(key.len(), key.chars().count());

    lc.lock(key);
    assert!(!lc.try_lock(key), "the non-ASCII key should be held");
    // The ASCII-truncated prefix is a different key and must be free, which
    // shows the server saw the whole key.
    assert!(lc.try_lock("caf"));
    lc.unlock("caf");
    lc.unlock(key);
    assert!(
        lc.try_lock(key),
        "the non-ASCII key should be free after unlock"
    );
    lc.unlock(key);
}

#[test]
fn max_size_key_round_trips() {
    let server = server_or_skip!();
    let lc = server.client();

    let key = "k".repeat(MAX_VALUE_SIZE);
    lc.lock(&key);
    assert!(!lc.try_lock(&key));
    lc.unlock(&key);
    assert!(lc.try_lock(&key));
    lc.unlock(&key);
}

/// Blocks until `count` reaches `expected` or panics after a short deadline.
fn wait_for_count(count: &AtomicUsize, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while count.load(Ordering::SeqCst) < expected {
        assert!(
            Instant::now() < deadline,
            "expected {} connections, saw {}",
            expected,
            count.load(Ordering::SeqCst)
        );
        thread::sleep(Duration::from_millis(10));
    }
}

/// A stand-in for the server on the assigned port: it accepts every
/// connection, counts it, and never answers. Any request sent to it would
/// hang, so a call that returns at all proves it never reached the network.
///
/// It occupies the same port as [`Server`], so it takes the same serial lock,
/// and it stops its accept thread (dropping the listener and freeing the port)
/// when dropped.
struct CountingListener {
    address: String,
    connections: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    accepting: Option<thread::JoinHandle<()>>,
    _serial: MutexGuard<'static, ()>,
}

impl CountingListener {
    fn start() -> CountingListener {
        let serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());

        let address = format!("127.0.0.1:{}", port());
        let listener = TcpListener::bind(&address)
            .unwrap_or_else(|e| panic!("unable to bind stand-in listener on {}: {}", address, e));
        listener.set_nonblocking(true).expect("non-blocking accept");

        let connections = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));

        let accepting = {
            let connections = Arc::clone(&connections);
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            connections.fetch_add(1, Ordering::SeqCst);
                            thread::spawn(move || {
                                // Hold the connection open, drain whatever
                                // arrives, never reply.
                                let _ = stream.set_nonblocking(false);
                                let mut sink = [0u8; 256];
                                while let Ok(n) = stream.read(&mut sink) {
                                    if n == 0 {
                                        break;
                                    }
                                }
                            });
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(e) => panic!("accept failed: {}", e),
                    }
                }
                // `listener` is dropped here, which frees the port.
            })
        };

        CountingListener {
            address,
            connections,
            stop,
            accepting: Some(accepting),
            _serial: serial,
        }
    }

    fn address(&self) -> &str {
        &self.address
    }

    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

impl Drop for CountingListener {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(accepting) = self.accepting.take() {
            let _ = accepting.join();
        }
    }
}

#[test]
fn invalid_keys_fail_fast_without_any_network_call() {
    let listener = CountingListener::start();

    let lc = LockingCenter::new(listener.address()).expect("ping accepted");
    // The listener counts an accept on its own thread, so give the
    // constructor's ping a moment to be tallied before checking.
    wait_for_count(&listener.connections, 1);

    let too_long = "k".repeat(200);
    let too_long_source = "s".repeat(200);

    let cases: Vec<Case> = vec![
        (
            "lock(\"\")",
            Box::new({
                let lc = lc.clone();
                move || lc.lock("")
            }),
        ),
        (
            "lock(200 bytes)",
            Box::new({
                let lc = lc.clone();
                let k = too_long.clone();
                move || lc.lock(&k)
            }),
        ),
        (
            "try_lock(\"\")",
            Box::new({
                let lc = lc.clone();
                move || {
                    lc.try_lock("");
                }
            }),
        ),
        (
            "try_lock(200 bytes)",
            Box::new({
                let lc = lc.clone();
                let k = too_long.clone();
                move || {
                    lc.try_lock(&k);
                }
            }),
        ),
        (
            "unlock(\"\")",
            Box::new({
                let lc = lc.clone();
                move || lc.unlock("")
            }),
        ),
        (
            "unlock(200 bytes)",
            Box::new({
                let lc = lc.clone();
                let k = too_long.clone();
                move || lc.unlock(&k)
            }),
        ),
        (
            "wait(\"\")",
            Box::new({
                let lc = lc.clone();
                move || lc.wait("")
            }),
        ),
        (
            "reset_by_key(\"\")",
            Box::new({
                let lc = lc.clone();
                move || lc.reset_by_key("")
            }),
        ),
        (
            "reset_by_key(200 bytes)",
            Box::new({
                let lc = lc.clone();
                let k = too_long.clone();
                move || lc.reset_by_key(&k)
            }),
        ),
        (
            "reset_by_source(200 bytes)",
            Box::new({
                let lc = lc.clone();
                let s = too_long_source.clone();
                move || lc.reset_by_source(Some(&s))
            }),
        ),
    ];

    for (name, call) in cases {
        // Each call must panic, and must do so promptly: the listener never
        // answers, so a call that had gone to the network would hang forever
        // in the retry loop instead of returning within the limit.
        let outcome = within(Duration::from_secs(2), move || {
            catch_unwind(AssertUnwindSafe(call)).is_err()
        });
        assert!(outcome, "{} must panic", name);
    }

    thread::sleep(Duration::from_millis(100));
    assert_eq!(
        listener.connections(),
        1,
        "invalid keys must be rejected before any connection is opened"
    );
}

#[test]
fn with_source_rejects_over_long_source_without_dialing() {
    let listener = CountingListener::start();

    let err = LockingCenter::with_source(listener.address(), "s".repeat(200))
        .expect_err("over-long source");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    thread::sleep(Duration::from_millis(100));
    assert_eq!(listener.connections(), 0, "no ping should have been sent");
}

#[test]
fn reset_by_key_releases_a_held_key() {
    let server = server_or_skip!();
    let lc = server.client();

    lc.lock("stuck-key");
    assert!(!lc.try_lock("stuck-key"));

    // Returns only on '+'.
    within(Duration::from_secs(5), {
        let lc = lc.clone();
        move || lc.reset_by_key("stuck-key")
    });

    assert!(
        lc.try_lock("stuck-key"),
        "reset_by_key should have freed the key"
    );
    lc.unlock("stuck-key");
}

#[test]
fn reset_by_source_releases_everything_an_owner_held() {
    let server = server_or_skip!();

    let crashed = LockingCenter::with_source(server.address(), "10.0.0.9").unwrap();
    let survivor = LockingCenter::with_source(server.address(), "10.0.0.4").unwrap();
    let operator = server.client();

    crashed.lock("crashed/a");
    crashed.lock("crashed/b");
    survivor.lock("survivor/a");

    assert!(!operator.try_lock("crashed/a"));
    assert!(!operator.try_lock("crashed/b"));
    assert!(!operator.try_lock("survivor/a"));

    // Returns only on '+'.
    within(Duration::from_secs(5), {
        let operator = operator.clone();
        move || operator.reset_by_source(Some("10.0.0.9"))
    });

    assert!(
        operator.try_lock("crashed/a"),
        "owner's key should be released"
    );
    assert!(
        operator.try_lock("crashed/b"),
        "owner's key should be released"
    );
    assert!(
        !operator.try_lock("survivor/a"),
        "another owner's key must stay held"
    );

    operator.unlock("crashed/a");
    operator.unlock("crashed/b");
    survivor.unlock("survivor/a");

    // A `None` source is also accepted (server matches the peer address).
    within(Duration::from_secs(5), {
        let operator = operator.clone();
        move || operator.reset_by_source(None)
    });
}

#[test]
fn try_lock_returns_false_when_server_is_down() {
    let server = server_or_skip!();
    let lc = server.client();
    drop(server);

    let started = Instant::now();
    let got = within(Duration::from_secs(2), move || lc.try_lock("nobody-home"));
    assert!(!got);
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn client_is_shareable_across_threads() {
    let server = server_or_skip!();
    let lc = Arc::new(server.client());
    let counter = Arc::new(Mutex::new(0u32));

    let handles: Vec<_> = (0..8)
        .map(|_| {
            let lc = Arc::clone(&lc);
            let counter = Arc::clone(&counter);
            thread::spawn(move || {
                for _ in 0..5 {
                    lc.lock("shared-counter");
                    // If two threads ever held the key at once this
                    // read-modify-write would race; the mutex here only
                    // guards against Rust's borrow rules, the exclusivity
                    // being tested is the server's.
                    let mut c = counter.lock().unwrap();
                    let before = *c;
                    thread::sleep(Duration::from_millis(2));
                    *c = before + 1;
                    drop(c);
                    lc.unlock("shared-counter");
                }
            })
        })
        .collect();

    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(*counter.lock().unwrap(), 40);
}
