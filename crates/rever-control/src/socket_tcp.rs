//! The control socket over loopback TCP, for systems without Unix sockets (Windows).
//!
//! Same wire as the Unix version: one JSON request per line in, one JSON reply
//! per line out. The listener binds 127.0.0.1 on a port the system picks, so only
//! this machine can reach it. A Unix socket has file permissions as a second lock;
//! TCP has none, so the token is the only lock here and every request must carry it.
//!
//! ```text
//! → {"token":"…","tool":"list_requests","args":{}}
//! ← {"ok":true,"result":{…}}
//! ← {"ok":false,"error":"…"}
//! ```

use std::io::{BufRead, BufReader, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use serde_json::{Value, json};

/// The scheme the endpoint file puts in front of the address.
pub const SCHEME: &str = "tcp://";

/// One tool call, as the CLI wrote it.
pub struct Call {
    pub tool: String,
    pub args: Value,
}

impl Call {
    /// `{"tool":"list_requests","args":{…}}`; `args` may be left out.
    fn parse(request: &Value) -> Result<Call, String> {
        let tool = request["tool"]
            .as_str()
            .ok_or_else(|| "request has no `tool`".to_owned())?;
        let args = request.get("args").cloned().unwrap_or(Value::Null);
        Ok(Call {
            tool: tool.to_owned(),
            args,
        })
    }
}

/// What the transport hands back: a tool result, or the reason there is none.
pub struct Reply {
    pub ok: bool,
    pub payload: Value,
}

impl Reply {
    pub fn result(value: Value) -> Self {
        Self {
            ok: true,
            payload: value,
        }
    }

    pub fn error(message: impl Into<String>) -> Self {
        let message = message.into();
        Self {
            ok: false,
            payload: Value::String(message),
        }
    }

    fn to_line(&self) -> String {
        let envelope = if self.ok {
            json!({ "ok": true, "result": self.payload })
        } else {
            json!({ "ok": false, "error": self.payload })
        };
        format!("{envelope}\n")
    }
}

/// Runs one call. The adapter crate owns dispatch; this module owns the wire.
pub type Handler = Arc<dyn Fn(Call) -> Reply + Send + Sync>;

/// A listening socket. Dropping it stops the accept loop.
pub struct ControlServer {
    endpoint: String,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl ControlServer {
    /// `tcp://127.0.0.1:PORT`: what the endpoint file publishes and `connect` takes.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Stops the accept loop and waits for it to notice.
    pub fn close(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        if self.thread.is_none() {
            return;
        }
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for ControlServer {
    fn drop(&mut self) {
        self.stop();
    }
}

/// `tcp://127.0.0.1:PORT` (or a bare `127.0.0.1:PORT`) to a connected stream.
/// Only loopback addresses are accepted, so a bad endpoint file cannot send the
/// token to another machine.
pub fn connect(endpoint: &str) -> std::io::Result<TcpStream> {
    let text = endpoint.strip_prefix(SCHEME).unwrap_or(endpoint);
    let addr: SocketAddr = text
        .parse()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("{text}: {e}")))?;
    if !addr.ip().is_loopback() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "the control endpoint must be a loopback address",
        ));
    }
    TcpStream::connect(addr)
}

/// Binds a free loopback port and answers calls in the background.
///
/// Unlike the Unix version there is no path to take over: each run gets its own
/// port and publishes it in the endpoint file, so a second instance does not
/// conflict, and the newest endpoint file wins.
pub fn serve(token: &str, handler: Handler) -> Result<ControlServer, String> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .map_err(|e| format!("failed to bind a loopback port: {e}"))?;
    let addr = listener
        .local_addr()
        .map_err(|e| format!("failed to read the bound address: {e}"))?;
    // Polled rather than blocked, as in the Unix version.
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("failed to poll {addr}: {e}"))?;

    let stop = Arc::new(AtomicBool::new(false));
    let token = token.to_owned();
    let thread_stop = stop.clone();
    let thread = std::thread::Builder::new()
        .name("rever-control".to_owned())
        .spawn(move || {
            while !thread_stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, peer)) => {
                        // Loopback only: drop anything else (it cannot happen with
                        // this bind, but the check costs nothing).
                        if !peer.ip().is_loopback() {
                            continue;
                        }
                        // An accepted socket can inherit the listener's non-blocking
                        // flag; a write halfway through a large reply would then fail.
                        if stream.set_nonblocking(false).is_err() {
                            continue;
                        }
                        let _ = stream.set_nodelay(true);
                        let token = token.clone();
                        let handler = handler.clone();
                        let _ = std::thread::Builder::new()
                            .name("rever-control-client".to_owned())
                            .spawn(move || serve_client(stream, &token, &handler));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => continue,
                }
            }
        })
        .map_err(|e| format!("failed to start the control socket thread: {e}"))?;

    Ok(ControlServer {
        endpoint: format!("{SCHEME}{addr}"),
        stop,
        thread: Some(thread),
    })
}

fn serve_client(stream: TcpStream, token: &str, handler: &Handler) {
    let Ok(read_half) = stream.try_clone() else {
        return;
    };
    let mut writer = stream;
    for line in BufReader::new(read_half).lines() {
        let reply = match line {
            Ok(line) if !line.trim().is_empty() => answer(&line, token, handler),
            Ok(_) => continue,
            Err(_) => break,
        };
        if writer.write_all(reply.to_line().as_bytes()).is_err() {
            break;
        }
        let _ = writer.flush();
    }
}

fn answer(line: &str, token: &str, handler: &Handler) -> Reply {
    let Ok(request) = serde_json::from_str::<Value>(line) else {
        return Reply::error("request is not JSON");
    };
    if request["token"].as_str() != Some(token) {
        return Reply::error("bad token");
    }
    match Call::parse(&request) {
        Ok(call) => (handler)(call),
        Err(message) => Reply::error(message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufWriter;

    fn echo_handler() -> Handler {
        Arc::new(|call: Call| Reply::result(json!({ "tool": call.tool, "args": call.args })))
    }

    fn send(endpoint: &str, line: &str) -> Value {
        let stream = connect(endpoint).unwrap();
        let mut writer = BufWriter::new(stream.try_clone().unwrap());
        writeln!(writer, "{line}").unwrap();
        writer.flush().unwrap();
        let mut reader = BufReader::new(stream);
        let mut reply = String::new();
        reader.read_line(&mut reply).unwrap();
        serde_json::from_str(&reply).unwrap()
    }

    #[test]
    fn takes_tool_call_and_returns_result() {
        let server = serve("t0ken", echo_handler()).unwrap();
        let reply = send(
            server.endpoint(),
            r#"{"token":"t0ken","tool":"list_requests","args":{"limit":2}}"#,
        );
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["result"]["tool"], "list_requests");
        assert_eq!(reply["result"]["args"]["limit"], 2);
        server.close();
    }

    #[test]
    fn reply_larger_than_socket_buffer_arrives_in_full() {
        let big = "x".repeat(256 * 1024);
        let handler: Handler =
            Arc::new(move |_: Call| Reply::result(json!({ "text": big.clone() })));
        let server = serve("t0ken", handler).unwrap();
        let reply = send(server.endpoint(), r#"{"token":"t0ken","tool":"big"}"#);
        assert_eq!(reply["result"]["text"].as_str().unwrap().len(), 256 * 1024);
        server.close();
    }

    #[test]
    fn rejects_wrong_token() {
        let server = serve("t0ken", echo_handler()).unwrap();
        let reply = send(server.endpoint(), r#"{"token":"wrong","tool":"list_requests"}"#);
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["error"], "bad token");
        server.close();
    }

    #[test]
    fn two_servers_get_two_ports() {
        let a = serve("t0ken", echo_handler()).unwrap();
        let b = serve("t0ken", echo_handler()).unwrap();
        assert_ne!(a.endpoint(), b.endpoint());
        a.close();
        b.close();
    }

    #[test]
    fn connect_refuses_non_loopback_endpoint() {
        assert!(connect("tcp://8.8.8.8:80").is_err());
        assert!(connect("not an address").is_err());
    }

    #[test]
    fn closed_server_stops_answering() {
        let server = serve("t0ken", echo_handler()).unwrap();
        let endpoint = server.endpoint().to_owned();
        server.close();
        assert!(connect(&endpoint).is_err());
    }
}
