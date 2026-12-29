# electrumx-client

Minimal synchronous Rust client for the ElectrumX JSON-RPC protocol over plain
TCP. No async runtime, no TLS stack — just newline-delimited JSON-RPC for the
script-hash calls you need to look up addresses.

## API

- `Client::connect(host, port)` / `Client::connect_addr("host:port")`
- `get_history(script)` — transaction history for one `scriptPubKey`
- `get_histories(&[script])` — batched histories with adaptive batch size and
  reconnect/retry on connection failures
- `list_unspent(script)` — UTXOs for one `scriptPubKey`
- `get_balance(script)` — confirmed + unconfirmed balance
- `server_version(...)`, `ping()`, generic `call(method, params)`
- `Client::scripthash(script)` — `hex(reverse(sha256(script)))`

Types `HistoryEntry`, `Unspent` and `Balance` mirror the Electrum wire fields.

## Example

```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = electrumx_client::Client::connect_addr("127.0.0.1:50001")?;
    let script = hex::decode("76a914010966776006953d5567439e5e39f86a0d273bee88ac")?;
    for u in client.list_unspent(&script)? {
        println!("{}:{} {} sats", u.tx_hash, u.tx_pos, u.value);
    }
    Ok(())
}
```

## Notes

- Plain TCP only (Electrum protocol port 50001). Use a local server or a tunnel
  for anything remote.
- Batch history lookups retry with a halved batch size when a server drops
  large batches; failures beyond 8 retries are returned to the caller.
- Servers are untrusted input: malformed responses surface as `Error::Json` or
  `Error::Protocol`.

## Build and test

```bash
cargo test
cargo clippy --all-targets -- -D warnings
```

The test suite talks to an in-process mock TCP server, so it runs offline.

## License

Dual-licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.
