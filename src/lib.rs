//! Minimal synchronous ElectrumX JSON-RPC client over plain TCP.
//!
//! The client speaks newline-delimited JSON-RPC 2.0 (the Electrum protocol)
//! and covers the script-hash calls needed to look up addresses:
//!
//! * `blockchain.scripthash.get_history`
//! * `blockchain.scripthash.listunspent`
//! * `blockchain.scripthash.get_balance`
//!
//! plus `server.version` and `server.ping`.
//!
//! Batch history lookups adapt: some servers close the connection on large
//! batches, so on error the client reconnects and retries the failed chunk
//! with a halved batch size (down to one request per batch).
//!
//! Transport is plain TCP (no TLS); connect through a local node or a tunnel.
//!
//! # Example
//!
//! ```no_run
//! use electrumx_client::Client;
//!
//! let mut client = Client::connect_addr("127.0.0.1:50001")?;
//! let script = hex::decode("76a914010966776006953d5567439e5e39f86a0d273bee88ac")?;
//! let history = client.get_history(&script)?;
//! let utxos = client.list_unspent(&script)?;
//! println!("{} tx(s), {} utxo(s)", history.len(), utxos.len());
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::time::Duration;
use thiserror::Error;

const DEFAULT_BATCH_SIZE: usize = 24;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(90);

/// Errors returned by this crate.
#[derive(Debug, Error)]
pub enum Error {
    /// Network/transport I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// A response was not valid JSON or had an unexpected shape.
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    /// The server closed the connection mid-request.
    #[error("connection closed by server")]
    ConnectionClosed,
    /// The server answered with a JSON-RPC error object.
    #[error("RPC error {code}: {message}")]
    Rpc {
        /// JSON-RPC error code.
        code: i64,
        /// JSON-RPC error message.
        message: String,
    },
    /// A protocol-level problem (bad address, missing result, ...).
    #[error("protocol error: {0}")]
    Protocol(String),
}

/// Convenience result alias for this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// One history entry (`blockchain.scripthash.get_history` item).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryEntry {
    /// Transaction id as displayed (big-endian hex).
    pub tx_hash: String,
    /// Block height, or `-1` when unconfirmed.
    pub height: i64,
}

/// One unspent output (`blockchain.scripthash.listunspent` item).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unspent {
    /// Transaction id as displayed (big-endian hex).
    pub tx_hash: String,
    /// Output index.
    pub tx_pos: u32,
    /// Value in satoshis.
    pub value: u64,
    /// Block height, or `-1` when unconfirmed.
    pub height: i64,
}

/// Confirmed and unconfirmed balance in satoshis.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Balance {
    /// Confirmed balance in satoshis.
    pub confirmed: u64,
    /// Unconfirmed (mempool) balance in satoshis.
    pub unconfirmed: u64,
}

impl Balance {
    /// Total balance (`confirmed + unconfirmed`).
    #[must_use]
    pub fn total(&self) -> u64 {
        self.confirmed.saturating_add(self.unconfirmed)
    }
}

/// A connected ElectrumX client.
pub struct Client {
    host: String,
    port: u16,
    stream: TcpStream,
    reader: BufReader<TcpStream>,
    next_id: u64,
    batch_size: usize,
    timeout: Duration,
}

impl Client {
    /// Connect to `host:port` with the default 90-second read/write timeout.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`] when the connection fails.
    pub fn connect(host: &str, port: u16) -> Result<Self> {
        Self::connect_timeout(host, port, DEFAULT_TIMEOUT)
    }

    /// Connect to a `host:port` string.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Protocol`] for malformed addresses and [`Error::Io`]
    /// when the connection fails.
    pub fn connect_addr(addr: &str) -> Result<Self> {
        let (host, port) = addr.rsplit_once(':').ok_or_else(|| {
            Error::Protocol(format!("invalid address '{addr}' (expected host:port)"))
        })?;
        let port: u16 = port
            .parse()
            .map_err(|_| Error::Protocol(format!("invalid port in '{addr}'")))?;
        Self::connect(host, port)
    }

    /// Connect with an explicit read/write timeout.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`] when the connection fails.
    pub fn connect_timeout(host: &str, port: u16, timeout: Duration) -> Result<Self> {
        let stream = TcpStream::connect((host, port))?;
        stream.set_nodelay(true).ok();
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout.min(Duration::from_secs(30))))?;
        let reader = BufReader::new(stream.try_clone()?);
        Ok(Self {
            host: host.to_string(),
            port,
            stream,
            reader,
            next_id: 0,
            batch_size: DEFAULT_BATCH_SIZE,
            timeout,
        })
    }

    /// Re-open the underlying TCP connection (same host/port/timeout).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`] when reconnecting fails.
    pub fn reconnect(&mut self) -> Result<()> {
        let stream = TcpStream::connect((self.host.as_str(), self.port))?;
        stream.set_nodelay(true).ok();
        stream.set_read_timeout(Some(self.timeout))?;
        stream.set_write_timeout(Some(self.timeout.min(Duration::from_secs(30))))?;
        self.reader = BufReader::new(stream.try_clone()?);
        self.stream = stream;
        Ok(())
    }

    /// Set the maximum number of requests per `get_histories` batch.
    pub fn set_batch_size(&mut self, batch_size: usize) {
        self.batch_size = batch_size.max(1);
    }

    /// Electrum script hash: hex of `reverse(sha256(script))`.
    #[must_use]
    pub fn scripthash(script: &[u8]) -> String {
        let mut bytes = Sha256::digest(script);
        bytes.reverse();
        hex::encode(bytes)
    }

    /// Send a single JSON-RPC call and return its `result` value.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`], [`Error::Json`], [`Error::ConnectionClosed`] or
    /// [`Error::Rpc`].
    pub fn call(&mut self, method: &str, params: Value) -> Result<Value> {
        self.next_id += 1;
        let id = self.next_id;
        let req = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        self.send(&req)?;
        loop {
            let value = self.read_message()?;
            if value.get("id").and_then(Value::as_u64) != Some(id) {
                // Ignore notifications or responses to other requests.
                continue;
            }
            return result_of(&value);
        }
    }

    /// `server.version` handshake.
    ///
    /// # Errors
    ///
    /// Propagates transport and RPC errors.
    pub fn server_version(&mut self, client_name: &str, protocol: &str) -> Result<Value> {
        self.call("server.version", json!([client_name, protocol]))
    }

    /// `server.ping`.
    ///
    /// # Errors
    ///
    /// Propagates transport and RPC errors.
    pub fn ping(&mut self) -> Result<()> {
        let _ = self.call("server.ping", json!([]))?;
        Ok(())
    }

    /// Transaction history for one output script.
    ///
    /// # Errors
    ///
    /// Propagates transport, JSON and RPC errors.
    pub fn get_history(&mut self, script: &[u8]) -> Result<Vec<HistoryEntry>> {
        let result = self.call(
            "blockchain.scripthash.get_history",
            json!([Self::scripthash(script)]),
        )?;
        parse_history(&result)
    }

    /// Batched transaction histories: one entry per input script, in order.
    ///
    /// On a batch failure the connection is re-established and the failed
    /// chunk retried with a halved batch size (down to 1).
    ///
    /// # Errors
    ///
    /// Propagates transport, JSON and RPC errors after the retry budget is
    /// exhausted.
    pub fn get_histories(&mut self, scripts: &[Vec<u8>]) -> Result<Vec<Vec<HistoryEntry>>> {
        let mut out = Vec::with_capacity(scripts.len());
        let mut start = 0usize;
        let mut failures = 0u8;
        while start < scripts.len() {
            let end = (start + self.batch_size).min(scripts.len());
            match self.get_history_batch(&scripts[start..end]) {
                Ok(mut chunk) => {
                    out.append(&mut chunk);
                    start = end;
                }
                Err(e) => {
                    failures += 1;
                    let failed_len = end - start;
                    if failures > 8 || failed_len <= 1 {
                        return Err(e);
                    }
                    self.batch_size = (failed_len / 2).max(1);
                    self.reconnect()?;
                }
            }
        }
        Ok(out)
    }

    /// Unspent outputs for one output script.
    ///
    /// # Errors
    ///
    /// Propagates transport, JSON and RPC errors.
    pub fn list_unspent(&mut self, script: &[u8]) -> Result<Vec<Unspent>> {
        let result = self.call(
            "blockchain.scripthash.listunspent",
            json!([Self::scripthash(script)]),
        )?;
        Ok(serde_json::from_value(result)?)
    }

    /// Confirmed and unconfirmed balance for one output script.
    ///
    /// # Errors
    ///
    /// Propagates transport, JSON and RPC errors.
    pub fn get_balance(&mut self, script: &[u8]) -> Result<Balance> {
        let result = self.call(
            "blockchain.scripthash.get_balance",
            json!([Self::scripthash(script)]),
        )?;
        Ok(serde_json::from_value(result)?)
    }

    fn send(&mut self, value: &Value) -> Result<()> {
        self.stream.write_all(value.to_string().as_bytes())?;
        self.stream.write_all(b"\n")?;
        self.stream.flush()?;
        Ok(())
    }

    fn read_message(&mut self) -> Result<Value> {
        let mut line = String::new();
        if self.reader.read_line(&mut line)? == 0 {
            return Err(Error::ConnectionClosed);
        }
        Ok(serde_json::from_str(line.trim())?)
    }

    fn get_history_batch(&mut self, scripts: &[Vec<u8>]) -> Result<Vec<Vec<HistoryEntry>>> {
        let mut ids = Vec::with_capacity(scripts.len());
        let mut batch = Vec::with_capacity(scripts.len());
        for script in scripts {
            self.next_id += 1;
            ids.push(self.next_id);
            batch.push(json!({
                "jsonrpc": "2.0",
                "id": self.next_id,
                "method": "blockchain.scripthash.get_history",
                "params": [Self::scripthash(script)]
            }));
        }
        self.send(&Value::Array(batch))?;
        let mut results: Vec<Option<Vec<HistoryEntry>>> = vec![None; scripts.len()];
        let mut pending = scripts.len();
        while pending > 0 {
            let value = self.read_message()?;
            let items: Vec<&Value> = match value.as_array() {
                Some(arr) => arr.iter().collect(),
                None => vec![&value],
            };
            for item in items {
                let Some(id) = item.get("id").and_then(Value::as_u64) else {
                    continue;
                };
                let Some(slot) = ids.iter().position(|&x| x == id) else {
                    continue;
                };
                if results[slot].is_none() {
                    results[slot] = Some(parse_history(&result_of(item)?)?);
                    pending -= 1;
                }
            }
        }
        Ok(results.into_iter().map(Option::unwrap_or_default).collect())
    }
}

fn result_of(value: &Value) -> Result<Value> {
    if let Some(err) = value.get("error").filter(|e| !e.is_null()) {
        let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
        let message = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown error")
            .to_string();
        return Err(Error::Rpc { code, message });
    }
    match value.get("result") {
        Some(result) if !result.is_null() => Ok(result.clone()),
        _ => Ok(Value::Null),
    }
}

fn parse_history(result: &Value) -> Result<Vec<HistoryEntry>> {
    if result.is_null() {
        return Ok(Vec::new());
    }
    Ok(serde_json::from_value(result.clone())?)
}
