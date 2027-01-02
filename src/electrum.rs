//! Electrum protocol 1.4 lines over the module database.
//!
//! Answers `server.version`, `server.ping`, `server.banner`,
//! `blockchain.scripthash.get_history`, `blockchain.scripthash.subscribe`,
//! `blockchain.headers.subscribe`, and `blockchain.scripthash.get_mempool`.
//! The scripthash argument is the hex of [`crate::script_hash`] bytes.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use blvm_node::storage::database::Tree;
use blvm_protocol::Hash;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};

/// Same cap the node uses for one hosted stream read.
pub const MAX_ELECTRUM_LINE: usize = 1_048_576;
/// JSON-RPC batch length cap.
pub const MAX_ELECTRUM_BATCH: usize = 100;
/// Subscriptions one connection may hold.
pub const MAX_ELECTRUM_SUBSCRIPTIONS: usize = 200;
/// Bound on queued notifications for one connection.
pub const ELECTRUM_NOTIFY_QUEUE: usize = 32;
/// How long one Electrum write may stall.
const ELECTRUM_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// How long one Electrum read may stall with no complete line.
const ELECTRUM_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Concurrent standalone Electrum connections.
pub const MAX_ELECTRUM_CONNECTIONS: usize = 128;

fn lock_mutex<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

struct Waiter {
    id: u64,
    tx: mpsc::Sender<String>,
}

fn push_waiter(waiters: &mut Vec<Waiter>, id: u64, tx: mpsc::Sender<String>) {
    if waiters.iter().any(|waiter| waiter.id == id) {
        return;
    }
    waiters.push(Waiter { id, tx });
}

fn deliver(waiters: &mut Vec<Waiter>, line: &str) {
    waiters.retain(|waiter| waiter.tx.try_send(line.to_string()).is_ok());
}

async fn write_line(write: &mut (impl AsyncWriteExt + Unpin), bytes: &[u8]) -> Result<()> {
    tokio::time::timeout(ELECTRUM_WRITE_TIMEOUT, write.write_all(bytes))
        .await
        .map_err(|_| anyhow::anyhow!("electrum write timed out"))??;
    Ok(())
}

struct CappedLines<'a, R> {
    reader: &'a mut R,
}

impl<'a, R: AsyncBufRead + Unpin> CappedLines<'a, R> {
    fn new(reader: &'a mut R) -> Self {
        Self { reader }
    }

    async fn next_line(&mut self) -> std::io::Result<Option<String>> {
        let mut buf = Vec::new();
        loop {
            let available = self.reader.fill_buf().await?;
            if available.is_empty() {
                return if buf.is_empty() {
                    Ok(None)
                } else {
                    String::from_utf8(buf).map(Some).map_err(|error| {
                        std::io::Error::new(std::io::ErrorKind::InvalidData, error)
                    })
                };
            }
            if let Some(pos) = available.iter().position(|byte| *byte == b'\n') {
                if buf.len() + pos > MAX_ELECTRUM_LINE {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "electrum line exceeds 1 MiB",
                    ));
                }
                buf.extend_from_slice(&available[..pos]);
                self.reader.consume(pos + 1);
                if buf.last() == Some(&b'\r') {
                    buf.pop();
                }
                return String::from_utf8(buf)
                    .map(Some)
                    .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error));
            }
            if buf.len() + available.len() > MAX_ELECTRUM_LINE {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "electrum line exceeds 1 MiB",
                ));
            }
            buf.extend_from_slice(available);
            let consumed = available.len();
            self.reader.consume(consumed);
        }
    }
}
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tracing::info;

use crate::index::{self, txid_rpc_hex};

/// Listeners for one scripthash. A failed send drops that connection.
#[derive(Clone, Default)]
pub struct StatusHub {
    waiters: Arc<Mutex<HashMap<Hash, Vec<Waiter>>>>,
}

impl StatusHub {
    pub fn watch(&self, script_hash: Hash, id: u64, sender: mpsc::Sender<String>) {
        let mut waiters = lock_mutex(&self.waiters);
        push_waiter(waiters.entry(script_hash).or_default(), id, sender);
    }

    /// Push `blockchain.scripthash.subscribe` notifications for scripts whose rows changed.
    pub fn publish(&self, tree: &dyn Tree, script_hashes: &[Hash]) {
        let mut waiters = lock_mutex(&self.waiters);
        for script_hash in script_hashes {
            let Some(senders) = waiters.get_mut(script_hash) else {
                continue;
            };
            let line = notification_line(tree, script_hash);
            deliver(senders, &line);
            if senders.is_empty() {
                waiters.remove(script_hash);
            }
        }
    }

    /// Drop every waiter for connections that have gone away.
    pub fn drop_closed(&self) {
        let mut waiters = lock_mutex(&self.waiters);
        waiters.retain(|_, senders| {
            senders.retain(|waiter| !waiter.tx.is_closed());
            !senders.is_empty()
        });
    }
}

/// Listeners for `blockchain.headers.subscribe`. A failed send drops that connection.
#[derive(Clone, Default)]
pub struct HeaderHub {
    waiters: Arc<Mutex<Vec<Waiter>>>,
}

impl HeaderHub {
    pub fn watch(&self, id: u64, sender: mpsc::Sender<String>) {
        push_waiter(&mut lock_mutex(&self.waiters), id, sender);
    }

    /// Push the current tip, or JSON null when no header remains.
    pub fn publish(&self, tree: &dyn Tree) {
        let mut waiters = lock_mutex(&self.waiters);
        let line = header_notification(tree);
        deliver(&mut waiters, &line);
    }

    /// Drop waiters whose connection has gone away.
    pub fn drop_closed(&self) {
        lock_mutex(&self.waiters).retain(|waiter| !waiter.tx.is_closed());
    }
}

/// Bind `addr` and answer one JSON-RPC object, or a batch array, per line.
pub async fn serve(
    addr: std::net::SocketAddr,
    tree: Arc<dyn Tree>,
    hub: StatusHub,
    headers: HeaderHub,
) -> Result<()> {
    let listener = TcpListener::bind(addr).await?;
    info!("electrum listening on {addr}");
    serve_listener(listener, tree, hub, headers).await
}

/// Accept connections on an already-bound listener.
pub async fn serve_listener(
    listener: TcpListener,
    tree: Arc<dyn Tree>,
    hub: StatusHub,
    headers: HeaderHub,
) -> Result<()> {
    let slots = Arc::new(Semaphore::new(MAX_ELECTRUM_CONNECTIONS));
    loop {
        let (socket, _) = listener.accept().await?;
        let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
            tracing::debug!("electrum connection rejected (concurrent cap)");
            drop(socket);
            continue;
        };
        let tree = Arc::clone(&tree);
        let hub = hub.clone();
        let headers = headers.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(error) = handle_connection(socket, tree, hub, headers).await {
                tracing::debug!("electrum connection: {error}");
            }
        });
    }
}

struct HubDropGuard {
    hub: StatusHub,
    headers: HeaderHub,
}

impl Drop for HubDropGuard {
    fn drop(&mut self) {
        self.hub.drop_closed();
        self.headers.drop_closed();
    }
}

pub async fn handle_connection(
    socket: TcpStream,
    tree: Arc<dyn Tree>,
    hub: StatusHub,
    headers: HeaderHub,
) -> Result<()> {
    let _guard = HubDropGuard {
        hub: hub.clone(),
        headers: headers.clone(),
    };
    let (read, mut write) = socket.into_split();
    let mut reader = BufReader::new(read);
    let mut lines = CappedLines::new(&mut reader);
    let (sender, mut notes) = mpsc::channel(ELECTRUM_NOTIFY_QUEUE);
    let waiter_id = NEXT_WAITER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut session = SessionSubs::default();
    loop {
        tokio::select! {
            incoming = tokio::time::timeout(ELECTRUM_READ_TIMEOUT, lines.next_line()) => {
                match incoming {
                    Ok(Ok(Some(line))) if !line.is_empty() => {
                        let response = subscribe_and_reply(
                            tree.as_ref(),
                            &line,
                            waiter_id,
                            &sender,
                            &hub,
                            &headers,
                            &mut session,
                        );
                        write_line(&mut write, response.as_bytes()).await?;
                    }
                    Ok(Ok(Some(_))) => {}
                    Ok(Ok(None)) => break,
                    Ok(Err(error)) => return Err(error.into()),
                    Err(_) => break,
                }
            }
            note = notes.recv() => {
                let Some(note) = note else { break };
                write_line(&mut write, note.as_bytes()).await?;
            }
        }
    }
    Ok(())
}

static NEXT_WAITER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[derive(Default)]
struct SessionSubs {
    hashes: HashSet<Hash>,
    headers: bool,
}

fn subscribe_and_reply(
    tree: &dyn Tree,
    line: &str,
    waiter_id: u64,
    sender: &mpsc::Sender<String>,
    hub: &StatusHub,
    headers: &HeaderHub,
    session: &mut SessionSubs,
) -> String {
    if let Ok(Value::Array(batch)) = serde_json::from_str::<Value>(line.trim())
        && batch.len() > MAX_ELECTRUM_BATCH
    {
        return format!("{}\n", error_reply(Value::Null, -32600, "batch too large"));
    }
    let hashes = subscribe_hashes(line);
    let new_hashes = hashes
        .iter()
        .filter(|hash| !session.hashes.contains(*hash))
        .count();
    if session.hashes.len() + new_hashes > MAX_ELECTRUM_SUBSCRIPTIONS {
        return format!(
            "{}\n",
            error_reply(Value::Null, -32600, "too many subscriptions")
        );
    }
    for script_hash in hashes {
        if session.hashes.insert(script_hash) {
            hub.watch(script_hash, waiter_id, sender.clone());
        }
    }
    if subscribes_headers(line) && !session.headers {
        headers.watch(waiter_id, sender.clone());
        session.headers = true;
    }
    reply_line(tree, line)
}

fn header_notification(tree: &dyn Tree) -> String {
    let tip = index::header_tip(tree)
        .ok()
        .flatten()
        .map(|(height, bytes)| json!({"hex": hex::encode(bytes), "height": height}));
    format!(
        "{}\n",
        json!({
            "jsonrpc": "2.0",
            "method": "blockchain.headers.subscribe",
            "params": [tip],
        })
    )
}

fn subscribes_headers(line: &str) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(line.trim()) else {
        return false;
    };
    let requests = match value {
        Value::Array(items) => items,
        other => vec![other],
    };
    requests.into_iter().any(|request| {
        request.get("method").and_then(Value::as_str) == Some("blockchain.headers.subscribe")
    })
}

fn notification_line(tree: &dyn Tree, script_hash: &Hash) -> String {
    let params = json!([hex::encode(script_hash)]);
    let status = status_result(tree, &params).ok().flatten();
    format!(
        "{}\n",
        json!({
            "jsonrpc": "2.0",
            "method": "blockchain.scripthash.subscribe",
            "params": [hex::encode(script_hash), status],
        })
    )
}

fn subscribe_hashes(line: &str) -> Vec<Hash> {
    let Ok(value) = serde_json::from_str::<Value>(line.trim()) else {
        return Vec::new();
    };
    let requests = match value {
        Value::Array(items) => items,
        other => vec![other],
    };
    requests
        .into_iter()
        .filter_map(|request| {
            if request.get("method").and_then(Value::as_str)
                != Some("blockchain.scripthash.subscribe")
            {
                return None;
            }
            let hex_hash = request
                .get("params")
                .and_then(|params| params.get(0))
                .and_then(Value::as_str)?;
            let bytes = hex::decode(hex_hash.trim()).ok()?;
            if bytes.len() != 32 {
                return None;
            }
            let mut script_hash = [0u8; 32];
            script_hash.copy_from_slice(&bytes);
            Some(script_hash)
        })
        .collect()
}

/// One request line in, one response line out, including the trailing newline.
pub fn reply_line(tree: &dyn Tree, line: &str) -> String {
    let parsed = match serde_json::from_str::<Value>(line.trim()) {
        Ok(value) => value,
        Err(_) => {
            return format!("{}\n", error_reply(Value::Null, -32700, "parse error"));
        }
    };
    let reply = if let Value::Array(batch) = parsed {
        if batch.len() > MAX_ELECTRUM_BATCH {
            error_reply(Value::Null, -32600, "batch too large")
        } else {
            Value::Array(
                batch
                    .iter()
                    .map(|request| reply_one(tree, request))
                    .collect(),
            )
        }
    } else {
        reply_one(tree, &parsed)
    };
    format!("{reply}\n")
}

fn reply_one(tree: &dyn Tree, request: &Value) -> Value {
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
    let empty = Value::Array(Vec::new());
    let params = request.get("params").unwrap_or(&empty);
    match method {
        "server.version" => ok_reply(
            id,
            json!([concat!("blvm-index ", env!("CARGO_PKG_VERSION")), "1.4"]),
        ),
        "server.ping" => ok_reply(id, Value::Null),
        "server.banner" => ok_reply(id, json!("blvm-index")),
        "blockchain.scripthash.get_history" => match history_result(tree, params) {
            Ok(rows) => ok_reply(id, rows),
            Err(message) => error_reply(id, -32602, &message),
        },
        "blockchain.scripthash.get_mempool" => match mempool_result(tree, params) {
            Ok(rows) => ok_reply(id, rows),
            Err(message) => error_reply(id, -32602, &message),
        },
        "blockchain.scripthash.subscribe" => match status_result(tree, params) {
            Ok(status) => ok_reply(id, status.map(Value::String).unwrap_or(Value::Null)),
            Err(message) => error_reply(id, -32602, &message),
        },
        "blockchain.headers.subscribe" => match index::header_tip(tree) {
            Ok(Some((height, bytes))) => {
                ok_reply(id, json!({"hex": hex::encode(bytes), "height": height}))
            }
            Ok(None) => ok_reply(id, Value::Null),
            Err(error) => error_reply(id, -32603, &error.to_string()),
        },
        _ => error_reply(id, -32601, "method not found"),
    }
}

fn history_result(tree: &dyn Tree, params: &Value) -> Result<Value, String> {
    let rows = history_rows(tree, params)?;
    Ok(Value::Array(
        rows.into_iter()
            .map(|row| {
                json!({
                    "tx_hash": txid_rpc_hex(&row.txid),
                    "height": row.height,
                })
            })
            .collect(),
    ))
}

fn status_result(tree: &dyn Tree, params: &Value) -> Result<Option<String>, String> {
    let mut rows = history_rows(tree, params)?;
    rows.extend(mempool_status_rows(tree, params)?);
    Ok(history_status(&rows))
}

/// Electrum status: SHA256 of `tx_hash:height:` for each history row, hex-encoded.
/// No rows is `None`, which the protocol returns as JSON null.
fn history_status(rows: &[index::HistoryTx]) -> Option<String> {
    if rows.is_empty() {
        return None;
    }
    let mut payload = String::new();
    for row in rows {
        payload.push_str(&txid_rpc_hex(&row.txid));
        payload.push(':');
        payload.push_str(&row.height.to_string());
        payload.push(':');
    }
    Some(hex::encode(Sha256::digest(payload.as_bytes())))
}

fn mempool_result(tree: &dyn Tree, params: &Value) -> Result<Value, String> {
    let script_hash = script_hash_param(params)?;
    let rows = index::mempool_for(tree, &script_hash).map_err(|error| error.to_string())?;
    Ok(Value::Array(
        rows.into_iter()
            .map(|row| {
                json!({
                    "tx_hash": txid_rpc_hex(&row.txid),
                    "height": 0,
                    "fee": row.fee_sats,
                })
            })
            .collect(),
    ))
}

fn mempool_status_rows(tree: &dyn Tree, params: &Value) -> Result<Vec<index::HistoryTx>, String> {
    let script_hash = script_hash_param(params)?;
    let rows = index::mempool_for(tree, &script_hash).map_err(|error| error.to_string())?;
    Ok(rows
        .into_iter()
        .map(|row| index::HistoryTx {
            txid: row.txid,
            height: 0,
        })
        .collect())
}

fn history_rows(tree: &dyn Tree, params: &Value) -> Result<Vec<index::HistoryTx>, String> {
    let script_hash = script_hash_param(params)?;
    index::script_hash_history(tree, &script_hash).map_err(|error| error.to_string())
}

fn script_hash_param(params: &Value) -> Result<Hash, String> {
    let script_hash_hex = params
        .get(0)
        .and_then(Value::as_str)
        .ok_or_else(|| "scripthash hex required".to_string())?;
    let bytes = hex::decode(script_hash_hex.trim()).map_err(|error| error.to_string())?;
    if bytes.len() != 32 {
        return Err("scripthash must be 32 bytes".to_string());
    }
    let mut script_hash = [0u8; 32];
    script_hash.copy_from_slice(&bytes);
    Ok(script_hash)
}

struct HostedConn {
    leftover: Vec<u8>,
    notes: mpsc::Sender<String>,
    subscriptions: HashSet<Hash>,
    headers_subscribed: bool,
}

#[derive(Clone)]
enum NotifySink {
    Node(Arc<dyn blvm_node::module::traits::NodeAPI>),
    #[cfg(test)]
    Record(Arc<Mutex<Vec<Vec<u8>>>>),
}

impl NotifySink {
    async fn send(&self, conn_id: u64, bytes: Vec<u8>) -> Result<(), ()> {
        match self {
            Self::Node(api) => api.stream_send(conn_id, bytes).await.map_err(|_| ()),
            #[cfg(test)]
            Self::Record(sent) => {
                sent.lock().expect("hosted record").push(bytes);
                Ok(())
            }
        }
    }
}

/// Hosted Electrum sessions. Notifications leave through `NodeAPI::stream_send`.
#[derive(Clone)]
pub struct HostedElectrum {
    tree: Arc<dyn Tree>,
    hub: StatusHub,
    headers: HeaderHub,
    conns: Arc<Mutex<HashMap<u64, HostedConn>>>,
}

impl HostedElectrum {
    pub fn new(tree: Arc<dyn Tree>, hub: StatusHub, headers: HeaderHub) -> Self {
        Self {
            tree,
            hub,
            headers,
            conns: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn open(
        &self,
        conn_id: u64,
        node_api: Option<Arc<dyn blvm_node::module::traits::NodeAPI>>,
    ) {
        self.open_sink(conn_id, node_api.map(NotifySink::Node));
    }

    fn open_sink(&self, conn_id: u64, sink: Option<NotifySink>) {
        let (notes, mut rx) = mpsc::channel(ELECTRUM_NOTIFY_QUEUE);
        lock_mutex(&self.conns).insert(
            conn_id,
            HostedConn {
                leftover: Vec::new(),
                notes,
                subscriptions: HashSet::new(),
                headers_subscribed: false,
            },
        );
        if let Some(sink) = sink {
            tokio::spawn(async move {
                while let Some(line) = rx.recv().await {
                    if sink.send(conn_id, line.into_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    }

    /// Keep the notification receiver so a test can fill the bounded queue.
    #[cfg(test)]
    fn open_held(&self, conn_id: u64) -> mpsc::Receiver<String> {
        let (notes, rx) = mpsc::channel(ELECTRUM_NOTIFY_QUEUE);
        lock_mutex(&self.conns).insert(
            conn_id,
            HostedConn {
                leftover: Vec::new(),
                notes,
                subscriptions: HashSet::new(),
                headers_subscribed: false,
            },
        );
        rx
    }

    pub fn close(&self, conn_id: u64) {
        lock_mutex(&self.conns).remove(&conn_id);
        self.hub.drop_closed();
        self.headers.drop_closed();
    }

    pub fn data(
        &self,
        conn_id: u64,
        bytes: &[u8],
        node_api: Option<Arc<dyn blvm_node::module::traits::NodeAPI>>,
    ) -> Vec<u8> {
        self.data_sink(conn_id, bytes, node_api.map(NotifySink::Node))
    }

    fn data_sink(&self, conn_id: u64, bytes: &[u8], sink: Option<NotifySink>) -> Vec<u8> {
        if !lock_mutex(&self.conns).contains_key(&conn_id) {
            self.open_sink(conn_id, sink);
        }
        let (lines, notes, too_large) = {
            let mut conns = lock_mutex(&self.conns);
            let Some(conn) = conns.get_mut(&conn_id) else {
                return Vec::new();
            };
            conn.leftover.extend_from_slice(bytes);
            let mut lines = Vec::new();
            let mut too_large = false;
            while let Some(pos) = conn.leftover.iter().position(|byte| *byte == b'\n') {
                if pos > MAX_ELECTRUM_LINE {
                    conn.leftover.clear();
                    too_large = true;
                    break;
                }
                let mut line = conn.leftover.drain(..=pos).collect::<Vec<_>>();
                if line.last() == Some(&b'\n') {
                    line.pop();
                }
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                if line.is_empty() {
                    continue;
                }
                lines.push(String::from_utf8_lossy(&line).into_owned());
            }
            if !too_large && conn.leftover.len() > MAX_ELECTRUM_LINE {
                conn.leftover.clear();
                too_large = true;
            }
            (lines, conn.notes.clone(), too_large)
        };
        if too_large {
            return format!(
                "{}\n",
                error_reply(Value::Null, -32600, "request too large")
            )
            .into_bytes();
        }
        let mut replies = Vec::new();
        for text in lines {
            if let Ok(Value::Array(batch)) = serde_json::from_str::<Value>(text.trim())
                && batch.len() > MAX_ELECTRUM_BATCH
            {
                replies.extend_from_slice(
                    format!("{}\n", error_reply(Value::Null, -32600, "batch too large")).as_bytes(),
                );
                continue;
            }
            let hashes = subscribe_hashes(&text);
            let wants_headers = subscribes_headers(&text);
            let (over_cap, new_hashes, watch_headers) = {
                let mut conns = lock_mutex(&self.conns);
                let Some(conn) = conns.get_mut(&conn_id) else {
                    return replies;
                };
                let pending: Vec<Hash> = hashes
                    .iter()
                    .copied()
                    .filter(|hash| !conn.subscriptions.contains(hash))
                    .collect();
                if conn.subscriptions.len() + pending.len() > MAX_ELECTRUM_SUBSCRIPTIONS {
                    (true, Vec::new(), false)
                } else {
                    for script_hash in &pending {
                        conn.subscriptions.insert(*script_hash);
                    }
                    let watch_headers = wants_headers && !conn.headers_subscribed;
                    if watch_headers {
                        conn.headers_subscribed = true;
                    }
                    (false, pending, watch_headers)
                }
            };
            if !over_cap {
                for script_hash in new_hashes {
                    self.hub.watch(script_hash, conn_id, notes.clone());
                }
                if watch_headers {
                    self.headers.watch(conn_id, notes.clone());
                }
            }
            let response = if over_cap {
                format!(
                    "{}\n",
                    error_reply(Value::Null, -32600, "too many subscriptions")
                )
            } else {
                reply_line(self.tree.as_ref(), &text)
            };
            replies.extend_from_slice(response.as_bytes());
        }
        replies
    }
}

fn ok_reply(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn error_reply(id: Value, code: i32, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {"code": code, "message": message}
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::{TREE_NAME, index_block, index_mempool, rollback_from, script_hash};
    use blvm_protocol::block::calculate_tx_id;
    use blvm_protocol::{
        Block, BlockHeader, OutPoint, Transaction, TransactionInput, TransactionOutput,
    };
    use blvm_sdk::module::ModuleDb;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn tx(inputs: Vec<TransactionInput>, outputs: Vec<TransactionOutput>) -> Transaction {
        Transaction {
            version: 2,
            inputs: inputs.into(),
            outputs: outputs.into(),
            lock_time: 0,
        }
    }

    fn coinbase(value: i64, script: &[u8]) -> Transaction {
        tx(
            vec![TransactionInput {
                prevout: OutPoint {
                    hash: [0u8; 32],
                    index: 0xffff_ffff,
                },
                script_sig: Vec::new(),
                sequence: 0xffff_ffff,
            }],
            vec![TransactionOutput {
                value,
                script_pubkey: script.to_vec(),
            }],
        )
    }

    fn block(tx: Transaction) -> Block {
        Block::from_parts(BlockHeader::default(), Box::from(vec![tx]))
    }

    #[tokio::test]
    async fn get_history_lists_the_spend_and_disconnect_drops_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = ModuleDb::open(dir.path()).expect("module db");
        let tree = db.tree(TREE_NAME).expect("tree");
        let script_a = vec![0x51];
        let script_b = vec![0x52];
        let created = coinbase(50, &script_a);
        let created_txid = calculate_tx_id(&created);
        index_block(tree.as_ref(), &block(created), 1).unwrap();
        let spent = tx(
            vec![TransactionInput {
                prevout: OutPoint {
                    hash: created_txid,
                    index: 0,
                },
                script_sig: vec![0x00],
                sequence: 0xffff_ffff,
            }],
            vec![TransactionOutput {
                value: 40,
                script_pubkey: script_b.clone(),
            }],
        );
        let spent_txid = calculate_tx_id(&spent);
        index_block(tree.as_ref(), &block(spent), 2).unwrap();

        let hash_a = hex::encode(script_hash(&script_a));
        let request = json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "blockchain.scripthash.get_history",
            "params": [hash_a]
        });
        let response: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &request.to_string()).trim()).unwrap();
        let rows = response["result"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["tx_hash"], txid_rpc_hex(&created_txid));
        assert_eq!(rows[0]["height"], 1);
        assert_eq!(rows[1]["tx_hash"], txid_rpc_hex(&spent_txid));
        assert_eq!(rows[1]["height"], 2);

        assert_eq!(rollback_from(tree.as_ref(), 2).unwrap().0, 2);
        let after: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &request.to_string()).trim()).unwrap();
        let rows = after["result"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["height"], 1);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shared = Arc::clone(&tree);
        tokio::spawn(async move {
            let _ =
                serve_listener(listener, shared, StatusHub::default(), HeaderHub::default()).await;
        });
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let line = format!("{request}\n");
        socket.write_all(line.as_bytes()).await.unwrap();
        let mut buf = vec![0u8; 4096];
        let n = socket.read(&mut buf).await.unwrap();
        let tcp_reply: Value =
            serde_json::from_str(std::str::from_utf8(&buf[..n]).unwrap().trim()).unwrap();
        assert_eq!(tcp_reply["result"].as_array().unwrap().len(), 1);
        assert_eq!(tcp_reply["id"], 7);

        let version = reply_line(
            tree.as_ref(),
            r#"{"jsonrpc":"2.0","id":1,"method":"server.version","params":["client","1.4"]}"#,
        );
        assert!(version.contains("1.4"));
        let missing = reply_line(
            tree.as_ref(),
            r#"{"jsonrpc":"2.0","id":1,"method":"blockchain.scripthash.get_history","params":[]}"#,
        );
        assert!(missing.contains("-32602"));
    }

    #[test]
    fn subscribe_status_is_null_until_history_and_changes_on_disconnect() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = ModuleDb::open(dir.path()).expect("module db");
        let tree = db.tree(TREE_NAME).expect("tree");
        let script = vec![0x51];
        let hash = hex::encode(script_hash(&script));
        let subscribe = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "blockchain.scripthash.subscribe",
            "params": [hash]
        });
        let empty: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &subscribe.to_string()).trim()).unwrap();
        assert!(empty["result"].is_null());

        let created = coinbase(50, &script);
        let created_txid = calculate_tx_id(&created);
        index_block(tree.as_ref(), &block(created), 4).unwrap();
        let spent = tx(
            vec![TransactionInput {
                prevout: OutPoint {
                    hash: created_txid,
                    index: 0,
                },
                script_sig: Vec::new(),
                sequence: 0xffff_ffff,
            }],
            vec![TransactionOutput {
                value: 40,
                script_pubkey: vec![0x52],
            }],
        );
        let spent_txid = calculate_tx_id(&spent);
        index_block(tree.as_ref(), &block(spent), 5).unwrap();

        let both: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &subscribe.to_string()).trim()).unwrap();
        let expected_both = status_payload(&[
            (txid_rpc_hex(&created_txid), 4),
            (txid_rpc_hex(&spent_txid), 5),
        ]);
        assert_eq!(both["result"], expected_both);

        rollback_from(tree.as_ref(), 5).unwrap();
        let one: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &subscribe.to_string()).trim()).unwrap();
        assert_eq!(
            one["result"],
            status_payload(&[(txid_rpc_hex(&created_txid), 4)])
        );
    }

    #[tokio::test]
    async fn headers_subscribe_follows_the_indexed_tip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = ModuleDb::open(dir.path()).expect("module db");
        let tree = db.tree(TREE_NAME).expect("tree");
        let request = json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "blockchain.headers.subscribe",
            "params": []
        });
        let empty: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &request.to_string()).trim()).unwrap();
        assert!(empty["result"].is_null());

        index_block(tree.as_ref(), &block_at(coinbase(50, &[0x51]), 4), 4).unwrap();
        index_block(tree.as_ref(), &block_at(coinbase(50, &[0x52]), 5), 5).unwrap();
        let tip: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &request.to_string()).trim()).unwrap();
        assert_eq!(tip["result"]["height"], 5);
        assert!(tip["result"]["hex"].as_str().unwrap().ends_with("05000000"));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let headers = HeaderHub::default();
        let pushed = headers.clone();
        let shared = Arc::clone(&tree);
        tokio::spawn(async move {
            let _ = serve_listener(listener, shared, StatusHub::default(), headers).await;
        });
        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let mut lines = BufReader::new(socket).lines();
        let first: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(first["result"]["height"], 5);

        rollback_from(tree.as_ref(), 5).unwrap();
        pushed.publish(tree.as_ref());
        let note: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(note["method"], "blockchain.headers.subscribe");
        assert_eq!(note["params"][0]["height"], 4);
        assert!(
            note["params"][0]["hex"]
                .as_str()
                .unwrap()
                .ends_with("04000000")
        );
    }

    fn block_at(tx: Transaction, nonce: u64) -> Block {
        let header = BlockHeader {
            nonce,
            ..BlockHeader::default()
        };
        Block::from_parts(header, Box::from(vec![tx]))
    }

    #[test]
    fn get_mempool_lists_the_unconfirmed_spend_until_it_confirms() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = ModuleDb::open(dir.path()).expect("module db");
        let tree = db.tree(TREE_NAME).expect("tree");
        let script_a = vec![0x51];
        let script_b = vec![0x52];
        let created = coinbase(50, &script_a);
        let created_txid = calculate_tx_id(&created);
        index_block(tree.as_ref(), &block(created), 1).unwrap();
        let spent = tx(
            vec![TransactionInput {
                prevout: OutPoint {
                    hash: created_txid,
                    index: 0,
                },
                script_sig: Vec::new(),
                sequence: 0xffff_ffff,
            }],
            vec![TransactionOutput {
                value: 40,
                script_pubkey: script_b,
            }],
        );
        let spent_txid = calculate_tx_id(&spent);
        index_mempool(tree.as_ref(), &spent, 10).unwrap();

        let hash_a = hex::encode(script_hash(&script_a));
        let request = json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "blockchain.scripthash.get_mempool",
            "params": [hash_a]
        });
        let response: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &request.to_string()).trim()).unwrap();
        let rows = response["result"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["tx_hash"], txid_rpc_hex(&spent_txid));
        assert_eq!(rows[0]["height"], 0);
        assert_eq!(rows[0]["fee"], 10);

        let history = json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "blockchain.scripthash.get_history",
            "params": [hash_a]
        });
        let confirmed: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &history.to_string()).trim()).unwrap();
        assert_eq!(confirmed["result"].as_array().unwrap().len(), 1);

        let subscribe = json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "blockchain.scripthash.subscribe",
            "params": [hash_a]
        });
        let status: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &subscribe.to_string()).trim()).unwrap();
        assert_eq!(
            status["result"],
            status_payload(&[
                (txid_rpc_hex(&created_txid), 1),
                (txid_rpc_hex(&spent_txid), 0),
            ])
        );

        index_block(tree.as_ref(), &block(spent), 2).unwrap();
        let after: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &request.to_string()).trim()).unwrap();
        assert_eq!(after["result"], json!([]));
        let history_after: Value =
            serde_json::from_str(reply_line(tree.as_ref(), &history.to_string()).trim()).unwrap();
        assert_eq!(history_after["result"].as_array().unwrap().len(), 2);
    }

    fn status_payload(rows: &[(String, u64)]) -> String {
        let mut payload = String::new();
        for (tx_hash, height) in rows {
            payload.push_str(tx_hash);
            payload.push(':');
            payload.push_str(&height.to_string());
            payload.push(':');
        }
        hex::encode(Sha256::digest(payload.as_bytes()))
    }

    #[tokio::test]
    async fn hosted_session_holds_a_partial_line_until_newline() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let hosted = HostedElectrum::new(tree, StatusHub::default(), HeaderHub::default());
        hosted.open(7, None);
        let first = hosted.data(7, br#"{"id":1,"method":"server.ping""#, None);
        assert!(first.is_empty());
        let second = hosted.data(7, b",\"params\":[]}\n", None);
        let reply: Value = serde_json::from_slice(&second).unwrap();
        assert_eq!(reply["result"], Value::Null);
        hosted.close(7);
    }

    #[tokio::test]
    async fn hosted_subscribe_sends_the_status_notification() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let script = vec![0x51];
        index_block(tree.as_ref(), &block(coinbase(50, &script)), 3).unwrap();
        let hub = StatusHub::default();
        let hosted = HostedElectrum::new(Arc::clone(&tree), hub.clone(), HeaderHub::default());
        let sent = Arc::new(Mutex::new(Vec::new()));
        hosted.open_sink(9, Some(NotifySink::Record(Arc::clone(&sent))));
        let hash = hex::encode(script_hash(&script));
        let subscribe = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"blockchain.scripthash.subscribe\",\"params\":[\"{hash}\"]}}\n"
        );
        let reply = hosted.data_sink(
            9,
            subscribe.as_bytes(),
            Some(NotifySink::Record(Arc::clone(&sent))),
        );
        let parsed: Value = serde_json::from_slice(&reply).unwrap();
        assert!(parsed["result"].is_string());

        index_block(tree.as_ref(), &block(coinbase(40, &script)), 4).unwrap();
        hub.publish(tree.as_ref(), &[script_hash(&script)]);
        let note = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Some(bytes) = sent.lock().expect("hosted record").first().cloned() {
                    return bytes;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("hosted notification");
        let note: Value = serde_json::from_slice(&note).unwrap();
        assert_eq!(note["method"], "blockchain.scripthash.subscribe");
        assert_eq!(note["params"][0], hash);
        hosted.close(9);
    }

    #[tokio::test]
    async fn hosted_split_line_over_one_mib_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let hosted = HostedElectrum::new(tree, StatusHub::default(), HeaderHub::default());
        hosted.open(3, None);
        let first = vec![b'a'; MAX_ELECTRUM_LINE];
        assert!(hosted.data(3, &first, None).is_empty());
        let second = hosted.data(3, b"b", None);
        let reply: Value = serde_json::from_slice(&second).unwrap();
        assert_eq!(reply["error"]["message"], "request too large");
        hosted.close(3);
    }

    #[test]
    fn reply_line_rejects_a_batch_over_the_cap() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let batch: Vec<Value> = (0..=MAX_ELECTRUM_BATCH)
            .map(|id| json!({"jsonrpc":"2.0","id": id, "method":"server.ping","params":[]}))
            .collect();
        let reply: Value = serde_json::from_str(
            reply_line(tree.as_ref(), &Value::Array(batch).to_string()).trim(),
        )
        .unwrap();
        assert_eq!(reply["error"]["message"], "batch too large");
    }

    #[tokio::test]
    async fn duplicate_subscribe_sends_one_notification() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let script = vec![0x51];
        index_block(tree.as_ref(), &block(coinbase(50, &script)), 3).unwrap();
        let hub = StatusHub::default();
        let hosted = HostedElectrum::new(Arc::clone(&tree), hub.clone(), HeaderHub::default());
        let sent = Arc::new(Mutex::new(Vec::new()));
        hosted.open_sink(4, Some(NotifySink::Record(Arc::clone(&sent))));
        let hash = hex::encode(script_hash(&script));
        let subscribe = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"blockchain.scripthash.subscribe\",\"params\":[\"{hash}\"]}}\n"
        );
        hosted.data_sink(
            4,
            subscribe.as_bytes(),
            Some(NotifySink::Record(Arc::clone(&sent))),
        );
        hosted.data_sink(
            4,
            subscribe.as_bytes(),
            Some(NotifySink::Record(Arc::clone(&sent))),
        );
        index_block(tree.as_ref(), &block(coinbase(40, &script)), 4).unwrap();
        hub.publish(tree.as_ref(), &[script_hash(&script)]);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(sent.lock().expect("hosted record").len(), 1);
        hosted.close(4);
    }

    fn subscribe_line(id: u64, hash_hex: &str) -> String {
        format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"blockchain.scripthash.subscribe\",\"params\":[\"{hash_hex}\"]}}\n"
        )
    }

    fn hash_hex(n: u64) -> String {
        format!("{n:064x}")
    }

    #[tokio::test]
    async fn hosted_session_rejects_subscriptions_over_the_cap() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let hosted = HostedElectrum::new(tree, StatusHub::default(), HeaderHub::default());
        hosted.open(5, None);
        for n in 0..MAX_ELECTRUM_SUBSCRIPTIONS as u64 {
            let reply = hosted.data(5, subscribe_line(n, &hash_hex(n)).as_bytes(), None);
            let parsed: Value = serde_json::from_slice(&reply).unwrap();
            assert!(parsed.get("error").is_none(), "{parsed}");
        }
        let duplicate = hosted.data(5, subscribe_line(1, &hash_hex(0)).as_bytes(), None);
        let parsed: Value = serde_json::from_slice(&duplicate).unwrap();
        assert!(parsed.get("error").is_none(), "{parsed}");
        let over = hosted.data(
            5,
            subscribe_line(999, &hash_hex(MAX_ELECTRUM_SUBSCRIPTIONS as u64)).as_bytes(),
            None,
        );
        let parsed: Value = serde_json::from_slice(&over).unwrap();
        assert_eq!(parsed["error"]["message"], "too many subscriptions");
        hosted.close(5);
    }

    #[tokio::test]
    async fn standalone_session_rejects_subscriptions_over_the_cap() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ =
                serve_listener(listener, tree, StatusHub::default(), HeaderHub::default()).await;
        });
        let socket = TcpStream::connect(addr).await.unwrap();
        let mut lines = BufReader::new(socket).lines();
        for n in 0..MAX_ELECTRUM_SUBSCRIPTIONS as u64 {
            lines
                .get_mut()
                .write_all(subscribe_line(n, &hash_hex(n)).as_bytes())
                .await
                .unwrap();
            let reply: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert!(reply.get("error").is_none(), "{reply}");
        }
        lines
            .get_mut()
            .write_all(subscribe_line(999, &hash_hex(MAX_ELECTRUM_SUBSCRIPTIONS as u64)).as_bytes())
            .await
            .unwrap();
        let reply: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply["error"]["message"], "too many subscriptions");
    }

    #[tokio::test]
    async fn standalone_line_over_one_mib_closes_the_connection() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ =
                serve_listener(listener, tree, StatusHub::default(), HeaderHub::default()).await;
        });
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let oversized = vec![b'a'; MAX_ELECTRUM_LINE + 1];
        socket.write_all(&oversized).await.unwrap();
        let mut buf = vec![0u8; 16];
        let closed = tokio::time::timeout(std::time::Duration::from_secs(2), socket.read(&mut buf))
            .await
            .expect("oversized standalone line should close")
            .unwrap();
        assert_eq!(closed, 0);
    }

    #[tokio::test]
    async fn full_notify_queue_drops_the_hosted_waiter() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let script = vec![0x51];
        index_block(tree.as_ref(), &block(coinbase(50, &script)), 3).unwrap();
        let hub = StatusHub::default();
        let hosted = HostedElectrum::new(Arc::clone(&tree), hub.clone(), HeaderHub::default());
        let _held = hosted.open_held(11);
        let hash = hex::encode(script_hash(&script));
        hosted.data(11, subscribe_line(1, &hash).as_bytes(), None);
        let script_hash = script_hash(&script);
        for _ in 0..=ELECTRUM_NOTIFY_QUEUE {
            hub.publish(tree.as_ref(), &[script_hash]);
        }
        let still_watching = {
            let waiters = lock_mutex(&hub.waiters);
            waiters
                .get(&script_hash)
                .is_some_and(|senders| senders.iter().any(|waiter| waiter.id == 11))
        };
        assert!(!still_watching, "full notify queue should drop the waiter");
        hosted.close(11);
    }

    #[tokio::test]
    async fn poisoned_hosted_mutex_still_answers() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let hosted = HostedElectrum::new(tree, StatusHub::default(), HeaderHub::default());
        let conns = Arc::clone(&hosted.conns);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = conns.lock().unwrap();
            panic!("poison hosted conns");
        }));
        assert!(hosted.conns.lock().is_err());
        hosted.open(8, None);
        let reply = hosted.data(
            8,
            br#"{"jsonrpc":"2.0","id":1,"method":"server.ping","params":[]}"#.as_slice(),
            None,
        );
        assert!(reply.is_empty());
        let reply = hosted.data(8, b"\n", None);
        let parsed: Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(parsed["result"], Value::Null);
        hosted.close(8);
    }

    #[tokio::test]
    async fn standalone_disconnect_prunes_hub_waiters() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let hub = StatusHub::default();
        let headers = HeaderHub::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hub_serve = hub.clone();
        let headers_serve = headers.clone();
        tokio::spawn(async move {
            let _ = serve_listener(listener, tree, hub_serve, headers_serve).await;
        });
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let hash = hash_hex(1);
        socket
            .write_all(subscribe_line(1, &hash).as_bytes())
            .await
            .unwrap();
        let mut buf = vec![0u8; 4096];
        let _ = socket.read(&mut buf).await.unwrap();
        drop(socket);
        let mut remaining = 1usize;
        for _ in 0..40 {
            remaining = {
                let waiters = lock_mutex(&hub.waiters);
                waiters.values().map(Vec::len).sum::<usize>()
            };
            if remaining == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert_eq!(remaining, 0, "disconnect must drop scripthash waiters");
    }

    #[tokio::test]
    async fn oversized_subscribe_batch_does_not_watch() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let hub = StatusHub::default();
        let hosted = HostedElectrum::new(tree, hub.clone(), HeaderHub::default());
        hosted.open(6, None);
        let batch: Vec<Value> = (0..=MAX_ELECTRUM_BATCH)
            .map(|id| {
                json!({
                    "jsonrpc":"2.0",
                    "id": id,
                    "method":"blockchain.scripthash.subscribe",
                    "params":[hash_hex(id as u64)]
                })
            })
            .collect();
        let mut line = Value::Array(batch).to_string();
        line.push('\n');
        let reply = hosted.data(6, line.as_bytes(), None);
        let parsed: Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(parsed["error"]["message"], "batch too large");
        let remaining = {
            let waiters = lock_mutex(&hub.waiters);
            waiters.values().map(Vec::len).sum::<usize>()
        };
        assert_eq!(remaining, 0, "oversized batch must not register watches");
        hosted.close(6);
    }

    #[tokio::test]
    async fn standalone_connection_cap_drops_the_next_socket() {
        let dir = tempfile::tempdir().unwrap();
        let db = ModuleDb::open(dir.path()).unwrap();
        let tree = db.tree(TREE_NAME).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ =
                serve_listener(listener, tree, StatusHub::default(), HeaderHub::default()).await;
        });
        let mut held = Vec::new();
        for _ in 0..MAX_ELECTRUM_CONNECTIONS {
            held.push(TcpStream::connect(addr).await.unwrap());
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let mut extra = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 8];
        let read = tokio::time::timeout(std::time::Duration::from_secs(2), extra.read(&mut buf))
            .await
            .expect("capped connection closes")
            .expect("read");
        assert_eq!(read, 0, "the 129th Electrum connection must be dropped");
        drop(held);
    }
}
