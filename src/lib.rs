//! Rust client for [Locking-Center](https://github.com/freakmaxi/locking-center),
//! a mutex point that synchronizes access to shared resources between
//! different services.
//!
//! Lock a key before you touch the resource, do the work, unlock the key. Only
//! one caller holds a given key at a time, the rest queue up and are served in
//! order.
//!
//! ```no_run
//! use locking_center_client::LockingCenter;
//!
//! let m = LockingCenter::new("localhost:22119").expect("server unreachable");
//!
//! m.lock("locking-key");
//! println!("Hello from the locked area!");
//! m.unlock("locking-key");
//! ```
//!
//! The client mirrors the official Go client exactly: every call opens its own
//! short-lived TCP connection, `lock`, `unlock` and the resets retry until the
//! server answers success, and `try_lock` makes exactly one attempt. It uses
//! only `std::net`, there are no dependencies.

use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::thread;
use std::time::Duration;

/// The wire actions understood by the server. The numeric value is the first
/// byte of every request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Action {
    Lock = 1,
    Unlock = 2,
    ResetByKey = 3,
    ResetBySource = 4,
    TryLock = 5,
}

/// Delay between two attempts of a call that keeps retrying, so a down server
/// or a rejected request does not turn the loop into a busy wait that pegs a
/// core. A successful lock blocks on the server rather than spinning here, so
/// the delay is only ever paid on failure.
const QUEUE_RETRY_DURATION: Duration = Duration::from_millis(500);

/// The largest key or source address a request can carry. The server reads a
/// size as a signed byte, so anything above 127 can never be sent and is a
/// caller mistake, not a transient failure.
pub const MAX_VALUE_SIZE: usize = 127;

/// The answer byte the server sends when a request succeeded.
const ANSWER_SUCCESS: u8 = b'+';

/// Fails fast on a key that can never succeed, rather than letting the
/// keep-trying loops spin on it forever. Length is the UTF-8 byte count, which
/// is what the size prefix on the wire has to carry.
fn check_key(key: &str) {
    if key.is_empty() {
        panic!("locking-center: key can not be empty");
    }
    if key.len() > MAX_VALUE_SIZE {
        panic!(
            "locking-center: key can not be longer than {} bytes",
            MAX_VALUE_SIZE
        );
    }
}

/// Fails fast on a source address that can never be sent.
fn check_source(source: &str) {
    if source.len() > MAX_VALUE_SIZE {
        panic!(
            "locking-center: source address can not be longer than {} bytes",
            MAX_VALUE_SIZE
        );
    }
}

/// Builds the request bytes for one action.
///
/// Layout, all sizes a single byte counting the bytes that follow:
///
/// ```text
/// Lock          [1][keySize][key][sourceSize][source]
/// Unlock        [2][keySize][key]
/// ResetByKey    [3][keySize][key]
/// ResetBySource [4][sourceSize][source]
/// TryLock       [5][keySize][key][sourceSize][source]
/// ```
///
/// The size prefix is the number of bytes that follow, so it is taken from the
/// UTF-8 encoding (`str::len`), never from a character count. For a non-ASCII
/// key the two differ and the server would read a truncated key and desync on
/// the rest of the packet.
///
/// Callers validate sizes before reaching here; this function only encodes.
pub(crate) fn encode(action: Action, key: &str, source: Option<&str>) -> Vec<u8> {
    let key = key.as_bytes();
    let source = source.map(str::as_bytes).unwrap_or(&[]);

    let mut packet = Vec::with_capacity(1 + 1 + key.len() + 1 + source.len());
    packet.push(action as u8);

    match action {
        Action::Lock | Action::TryLock | Action::Unlock | Action::ResetByKey => {
            packet.push(key.len() as u8);
            packet.extend_from_slice(key);
        }
        Action::ResetBySource => {}
    }

    match action {
        Action::Lock | Action::TryLock | Action::ResetBySource => {
            packet.push(source.len() as u8);
            packet.extend_from_slice(source);
        }
        Action::Unlock | Action::ResetByKey => {}
    }

    packet
}

/// A handle to a Locking-Center server.
///
/// It holds nothing but the resolved server address and the optional source
/// address, so it is cheap to clone and safe to share between threads (it is
/// `Send + Sync`). Every call opens its own short-lived TCP connection; there
/// is no pool to manage and nothing to close.
#[derive(Clone)]
pub struct LockingCenter {
    address: SocketAddr,
    source: Option<String>,
}

impl fmt::Debug for LockingCenter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LockingCenter")
            .field("address", &self.address)
            .field("source", &self.source)
            .finish()
    }
}

impl LockingCenter {
    /// Connects to the server at `address` (`"host:port"`), letting the server
    /// fall back to the connection's peer address as the owner of each lock.
    ///
    /// The constructor dials the server once to make sure it is reachable and
    /// returns an error if it is not.
    pub fn new<A: ToSocketAddrs>(address: A) -> io::Result<Self> {
        Self::build(address, None)
    }

    /// Connects to the server at `address` (`"host:port"`) with a source
    /// address that identifies this owner for crash recovery, see
    /// [`reset_by_source`](Self::reset_by_source). On Kubernetes, pass the pod
    /// IP.
    ///
    /// Returns an error if the source is longer than [`MAX_VALUE_SIZE`] bytes
    /// (checked before any network I/O) or if the server is unreachable.
    pub fn with_source<A: ToSocketAddrs, S: Into<String>>(
        address: A,
        source: S,
    ) -> io::Result<Self> {
        Self::build(address, Some(source.into()))
    }

    fn build<A: ToSocketAddrs>(address: A, source: Option<String>) -> io::Result<Self> {
        if let Some(source) = &source {
            if source.len() > MAX_VALUE_SIZE {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "source address can not be longer than {} bytes",
                        MAX_VALUE_SIZE
                    ),
                ));
            }
        }

        // Prefer IPv4, the way the Go client's ResolveTCPAddr does. A dual
        // stack host name such as "localhost" resolves to ::1 first on many
        // systems, and the server listens on IPv4 only.
        let mut candidates: Vec<SocketAddr> = address.to_socket_addrs()?.collect();
        candidates.sort_by_key(|a| a.is_ipv6());
        let address = candidates.into_iter().next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "address did not resolve to any socket address",
            )
        })?;

        let lc = LockingCenter { address, source };
        lc.ping()?;
        Ok(lc)
    }

    /// The resolved address of the server.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// The source address this client identifies itself with, if any.
    pub fn source(&self) -> Option<&str> {
        self.source.as_deref()
    }

    fn ping(&self) -> io::Result<()> {
        let stream = TcpStream::connect(self.address)?;
        drop(stream);
        Ok(())
    }

    /// One request on one fresh connection: connect, write the packet, read a
    /// single answer byte, close.
    ///
    /// Returns `Ok(true)` on `'+'`, `Ok(false)` on any other answer byte (`'-'`
    /// or `'#'`), and `Err` when the connection could not be made, the write
    /// failed or the server closed the connection without answering.
    ///
    /// No read timeout is ever set: for a lock the server holds the connection
    /// open for as long as the key is held by its current owner, which is
    /// unbounded.
    fn query(&self, action: Action, key: &str, source: Option<&str>) -> io::Result<bool> {
        let mut stream = TcpStream::connect(self.address)?;
        stream.write_all(&encode(action, key, source))?;

        let mut answer = [0u8; 1];
        stream.read_exact(&mut answer)?;

        Ok(answer[0] == ANSWER_SUCCESS)
    }

    /// Repeats `query` until the server answers success, sleeping
    /// [`QUEUE_RETRY_DURATION`] after every failure.
    fn retry(&self, action: Action, key: &str, source: Option<&str>, what: &str) {
        loop {
            match self.query(action, key, source) {
                Ok(true) => return,
                Ok(false) => eprintln!(
                    "WARN: {} error (keep trying): remote server execution error",
                    what
                ),
                Err(err) => eprintln!("WARN: connection failure (keep trying): {}", err),
            }
            thread::sleep(QUEUE_RETRY_DURATION);
        }
    }

    /// Acquires `key`, waiting in the server's queue until it is free.
    ///
    /// Blocks until the key is held. It keeps trying through connection
    /// failures and server errors with a short delay between attempts, so it
    /// returns only once the key is held.
    ///
    /// # Panics
    ///
    /// Panics before any network I/O if `key` is empty or longer than
    /// [`MAX_VALUE_SIZE`] bytes; such a key is a programming error that could
    /// never succeed.
    pub fn lock(&self, key: &str) {
        check_key(key);
        self.retry(Action::Lock, key, self.source.as_deref(), "locking");
    }

    /// Attempts to acquire `key` once and returns immediately, unlike
    /// [`lock`](Self::lock) which blocks until the key is free.
    ///
    /// Returns `true` when the key was acquired and `false` when it is held by
    /// somebody else, the server rejected the request, or the server could not
    /// be reached, so the caller decides whether to retry, wait or do
    /// something else. There is no retry loop.
    ///
    /// # Panics
    ///
    /// Panics before any network I/O if `key` is empty or longer than
    /// [`MAX_VALUE_SIZE`] bytes.
    pub fn try_lock(&self, key: &str) -> bool {
        check_key(key);

        match self.query(Action::TryLock, key, self.source.as_deref()) {
            Ok(acquired) => acquired,
            Err(err) => {
                eprintln!("WARN: try locking connection failure: {}", err);
                false
            }
        }
    }

    /// Releases `key` so the next queued request, if any, acquires it. Keeps
    /// retrying every 500 ms until the server answers
    /// success.
    ///
    /// # Panics
    ///
    /// Panics before any network I/O if `key` is empty or longer than
    /// [`MAX_VALUE_SIZE`] bytes.
    pub fn unlock(&self, key: &str) {
        check_key(key);
        self.retry(Action::Unlock, key, None, "unlocking");
    }

    /// Blocks until `key` is free, then releases it right away without keeping
    /// it. It is [`lock`](Self::lock) followed by [`unlock`](Self::unlock): a
    /// way to pause until whoever holds the key is done, when there is no work
    /// of your own to protect.
    ///
    /// # Panics
    ///
    /// Panics before any network I/O if `key` is empty or longer than
    /// [`MAX_VALUE_SIZE`] bytes.
    pub fn wait(&self, key: &str) {
        self.lock(key);
        self.unlock(key);
    }

    /// Force releases `key` no matter who holds it and lets the queued
    /// requests contend for it again. A lock is not tied to its connection, so
    /// a client that crashes while holding a key leaves it locked; this is how
    /// an operator or a supervisor clears such a stuck lock. Keeps retrying
    /// every 500 ms until the server answers success.
    ///
    /// # Panics
    ///
    /// Panics before any network I/O if `key` is empty or longer than
    /// [`MAX_VALUE_SIZE`] bytes.
    pub fn reset_by_key(&self, key: &str) {
        check_key(key);
        self.retry(Action::ResetByKey, key, None, "resetting");
    }

    /// Force releases every key held by the owner identified by `source`, the
    /// address a client was constructed with. It is the recovery path for a
    /// whole instance that went away, on Kubernetes typically a crashed pod's
    /// IP. Pass `None` to let the server fall back to this connection's peer
    /// address. Keeps retrying every 500 ms until the server
    /// answers success.
    ///
    /// # Panics
    ///
    /// Panics before any network I/O if `source` is longer than
    /// [`MAX_VALUE_SIZE`] bytes.
    pub fn reset_by_source(&self, source: Option<&str>) {
        if let Some(source) = source {
            check_source(source);
        }
        self.retry(Action::ResetBySource, "", source, "resetting");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_without_source() {
        assert_eq!(
            encode(Action::Lock, "locking-me", None),
            vec![1, 10, 108, 111, 99, 107, 105, 110, 103, 45, 109, 101, 0]
        );
    }

    #[test]
    fn lock_with_source() {
        assert_eq!(
            encode(Action::Lock, "locking-me", Some("10.0.0.4")),
            vec![
                1, 10, 108, 111, 99, 107, 105, 110, 103, 45, 109, 101, 8, 49, 48, 46, 48, 46, 48,
                46, 52
            ]
        );
    }

    #[test]
    fn try_lock_without_source() {
        assert_eq!(
            encode(Action::TryLock, "locking-me", None),
            vec![5, 10, 108, 111, 99, 107, 105, 110, 103, 45, 109, 101, 0]
        );
    }

    #[test]
    fn try_lock_with_source() {
        assert_eq!(
            encode(Action::TryLock, "k", Some("src")),
            vec![5, 1, 107, 3, 115, 114, 99]
        );
    }

    #[test]
    fn unlock_carries_no_source() {
        assert_eq!(
            encode(Action::Unlock, "locking-me", Some("ignored")),
            vec![2, 10, 108, 111, 99, 107, 105, 110, 103, 45, 109, 101]
        );
    }

    #[test]
    fn reset_by_key_carries_no_source() {
        assert_eq!(
            encode(Action::ResetByKey, "locking-me", Some("ignored")),
            vec![3, 10, 108, 111, 99, 107, 105, 110, 103, 45, 109, 101]
        );
    }

    #[test]
    fn reset_by_source_with_source() {
        assert_eq!(
            encode(Action::ResetBySource, "", Some("10.0.0.9")),
            vec![4, 8, 49, 48, 46, 48, 46, 48, 46, 57]
        );
    }

    #[test]
    fn reset_by_source_without_source_is_empty_size() {
        assert_eq!(encode(Action::ResetBySource, "", None), vec![4, 0]);
    }

    #[test]
    fn empty_source_and_absent_source_encode_identically() {
        assert_eq!(
            encode(Action::Lock, "k", Some("")),
            encode(Action::Lock, "k", None)
        );
    }

    #[test]
    fn non_ascii_key_size_is_utf8_byte_count() {
        // "café-ключ" is 9 characters but 14 UTF-8 bytes: é is 2 bytes and
        // each of the 4 Cyrillic letters is 2 bytes.
        let key = "café-ключ";
        assert_eq!(key.chars().count(), 9);
        assert_eq!(key.len(), 14);

        let packet = encode(Action::Lock, key, None);
        let mut expected = vec![1, 14];
        expected.extend_from_slice(key.as_bytes());
        expected.push(0);
        assert_eq!(packet, expected);
    }

    #[test]
    fn max_size_key_fits_in_one_signed_byte() {
        let key = "k".repeat(MAX_VALUE_SIZE);
        let packet = encode(Action::Unlock, &key, None);
        assert_eq!(packet[1], 127);
        assert_eq!(packet.len(), 2 + MAX_VALUE_SIZE);
    }

    #[test]
    fn check_key_accepts_boundaries() {
        check_key("k");
        check_key(&"k".repeat(MAX_VALUE_SIZE));
    }

    #[test]
    #[should_panic(expected = "key can not be empty")]
    fn check_key_rejects_empty() {
        check_key("");
    }

    #[test]
    #[should_panic(expected = "key can not be longer than 127 bytes")]
    fn check_key_rejects_over_long() {
        check_key(&"k".repeat(MAX_VALUE_SIZE + 1));
    }

    #[test]
    #[should_panic(expected = "key can not be longer than 127 bytes")]
    fn check_key_counts_utf8_bytes_not_chars() {
        // 64 two-byte characters: 64 chars, 128 bytes. Over the limit.
        check_key(&"é".repeat(64));
    }

    #[test]
    #[should_panic(expected = "source address can not be longer than 127 bytes")]
    fn check_source_rejects_over_long() {
        check_source(&"s".repeat(MAX_VALUE_SIZE + 1));
    }

    #[test]
    fn with_source_rejects_over_long_source_before_dialing() {
        // Port 1 on loopback is closed; if the client had dialed, the error
        // would be a connection error, not InvalidInput.
        let err = LockingCenter::with_source("127.0.0.1:1", "s".repeat(MAX_VALUE_SIZE + 1))
            .expect_err("over-long source must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn new_fails_when_server_unreachable() {
        let err = LockingCenter::new("127.0.0.1:1").expect_err("nothing listens on port 1");
        assert_ne!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn client_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<LockingCenter>();
    }
}
