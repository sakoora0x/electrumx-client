//! Offline tests against an in-process mock ElectrumX server.

use electrumx_client::{Client, Error};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

const SCRIPT_HEX: &str = "76a914010966776006953d5567439e5e39f86a0d273bee88ac";

fn script() -> Vec<u8> {
    hex::decode(SCRIPT_HEX).unwrap()
}

/// Start a one-connection mock server; returns its `127.0.0.1:port` address.
fn mock_server(handler: impl FnOnce(Value) -> Vec<Value> + Send + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut writer = stream;
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let request: Value = serde_json::from_str(line.trim()).unwrap();
        for response in handler(request) {
            writeln!(writer, "{response}").unwrap();
            writer.flush().unwrap();
        }
    });
    addr
}

#[test]
fn scripthash_matches_known_vectors() {
    assert_eq!(
        Client::scripthash(&script()),
        "81dea2f3ca310afd180d03b83600bb36d599a10198ddf095bef10e72db6c7b4d"
    );
    assert_eq!(
        Client::scripthash(b""),
        "55b852781b9995a44c939b64e441ae2724b96f99c8f4fb9a141cfc9842c4b0e3"
    );
}

#[test]
fn get_history_roundtrip() {
    let addr = mock_server(|req| {
        assert_eq!(req["method"], "blockchain.scripthash.get_history");
        assert_eq!(req["params"][0], Client::scripthash(&script()));
        vec![json!({
            "jsonrpc": "2.0",
            "id": req["id"],
            "result": [
                {"tx_hash": "aa", "height": 100},
                {"tx_hash": "bb", "height": -1}
            ]
        })]
    });
    let mut client = Client::connect_addr(&addr).unwrap();
    let history = client.get_history(&script()).unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].tx_hash, "aa");
    assert_eq!(history[1].height, -1);
}

#[test]
fn list_unspent_and_balance() {
    let addr = mock_server(|req| match req["method"].as_str().unwrap() {
        "blockchain.scripthash.listunspent" => vec![json!({
            "jsonrpc": "2.0", "id": req["id"],
            "result": [{"tx_hash": "cc", "tx_pos": 1, "value": 5000, "height": 42}]
        })],
        "blockchain.scripthash.get_balance" => vec![json!({
            "jsonrpc": "2.0", "id": req["id"],
            "result": {"confirmed": 5000, "unconfirmed": 7}
        })],
        other => panic!("unexpected method {other}"),
    });
    let mut client = Client::connect_addr(&addr).unwrap();
    match client.list_unspent(&script()).unwrap().as_slice() {
        [u] => {
            assert_eq!(u.tx_hash, "cc");
            assert_eq!(u.tx_pos, 1);
            assert_eq!(u.value, 5000);
        }
        other => panic!("unexpected utxos: {other:?}"),
    }
    // The one-shot mock server only serves one request line, so start another
    // for the balance call.
    let addr = mock_server(|req| {
        vec![json!({
            "jsonrpc": "2.0", "id": req["id"],
            "result": {"confirmed": 5000, "unconfirmed": 7}
        })]
    });
    let mut client = Client::connect_addr(&addr).unwrap();
    let balance = client.get_balance(&script()).unwrap();
    assert_eq!(balance.confirmed, 5000);
    assert_eq!(balance.unconfirmed, 7);
    assert_eq!(balance.total(), 5007);
}

#[test]
fn get_histories_batch_out_of_order() {
    let addr = mock_server(|req| {
        let arr = req.as_array().expect("batch must be an array");
        assert_eq!(arr.len(), 2);
        // Answer in reverse order on purpose.
        vec![Value::Array(
            arr.iter()
                .rev()
                .map(|r| {
                    json!({
                        "jsonrpc": "2.0",
                        "id": r["id"],
                        "result": [{"tx_hash": format!("tx-{}", r["id"]), "height": 1}]
                    })
                })
                .collect(),
        )]
    });
    let mut client = Client::connect_addr(&addr).unwrap();
    let histories = client.get_histories(&[vec![1u8], vec![2u8]]).unwrap();
    assert_eq!(histories.len(), 2);
    assert_eq!(histories[0][0].tx_hash, "tx-1");
    assert_eq!(histories[1][0].tx_hash, "tx-2");
}

#[test]
fn rpc_error_is_reported() {
    let addr = mock_server(|req| {
        vec![json!({
            "jsonrpc": "2.0",
            "id": req["id"],
            "error": {"code": -32601, "message": "unknown method"}
        })]
    });
    let mut client = Client::connect_addr(&addr).unwrap();
    match client.get_history(&script()) {
        Err(Error::Rpc { code, message }) => {
            assert_eq!(code, -32601);
            assert_eq!(message, "unknown method");
        }
        other => panic!("expected Rpc error, got {other:?}"),
    }
}

#[test]
fn failed_batch_reconnects_and_shrinks() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server = thread::spawn(move || {
        // First connection: read batch of 2, close without answering.
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        drop(reader);

        // Second connection: one request per batch, answer properly.
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut writer = stream;
        for _ in 0..2 {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let req: Value = serde_json::from_str(line.trim()).unwrap();
            let item = match &req {
                Value::Array(arr) => {
                    assert_eq!(arr.len(), 1, "batch must have shrunk to one request");
                    &arr[0]
                }
                Value::Object(_) => &req,
                other => panic!("unexpected request shape: {other}"),
            };
            writeln!(
                writer,
                "{}",
                json!({"jsonrpc": "2.0", "id": item["id"], "result": []})
            )
            .unwrap();
            writer.flush().unwrap();
        }
    });
    let mut client = Client::connect_timeout(
        "127.0.0.1",
        addr.rsplit(':').next().unwrap().parse().unwrap(),
        Duration::from_secs(5),
    )
    .unwrap();
    let histories = client.get_histories(&[vec![1u8], vec![2u8]]).unwrap();
    assert_eq!(histories.len(), 2);
    assert!(histories.iter().all(Vec::is_empty));
    server.join().unwrap();
}

#[test]
fn invalid_address_is_rejected() {
    assert!(Client::connect_addr("no-port").is_err());
}
