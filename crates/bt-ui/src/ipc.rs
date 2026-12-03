//! Single-instance IPC for forwarding CLI arguments (`magnet:` URIs and `.torrent` file paths)
//! into an already-running PeerCraft window.
//!
//! - **Unix (Linux & macOS):** Per-user Unix domain socket (`std::os::unix::net`).
//! - **Windows:** Local port file in `%LOCALAPPDATA%\PeerCraft\ipc.port` + `127.0.0.1` TCP listener.

use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};

use bt_ui::launch::LaunchInput;

#[cfg(any(unix, windows, test))]
use std::fs;
#[cfg(any(unix, windows, test))]
use std::io::{Read, Write};
#[cfg(any(unix, windows, test))]
use std::thread;

#[cfg(all(unix, not(target_os = "macos")))]
use std::os::unix::fs::MetadataExt;
#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};

#[cfg(any(windows, test))]
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
#[cfg(any(windows, test))]
use std::time::Duration;

#[cfg(any(unix, windows, test))]
use bt_ui::launch::{decode_ipc_payload, encode_ipc_payload};

#[cfg(any(unix, windows, test))]
const MAX_IPC_BYTES: u64 = 64 * 1024;

#[cfg(any(windows, test))]
const TCP_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);

#[cfg(any(windows, test))]
const TCP_IO_TIMEOUT: Duration = Duration::from_secs(2);

/// Guard that removes the IPC endpoint file (Unix socket or Windows port file)
/// when the primary PeerCraft instance exits cleanly.
pub struct IpcServerGuard {
    #[cfg(any(unix, windows))]
    endpoint_path: PathBuf,
    #[cfg(windows)]
    port: u16,
}

impl Drop for IpcServerGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            let _ = fs::remove_file(&self.endpoint_path);
        }
        #[cfg(windows)]
        {
            remove_port_file_if_owned(&self.endpoint_path, self.port);
        }
    }
}

#[cfg(any(windows, test))]
fn remove_port_file_if_owned(port_file: &Path, expected_port: u16) {
    let matches_owner = fs::read_to_string(port_file)
        .ok()
        .and_then(|s| s.trim().parse::<u16>().ok())
        .is_some_and(|p| p == expected_port);
    if matches_owner {
        let _ = fs::remove_file(port_file);
    }
}

#[cfg(any(unix, windows, test))]
fn dispatch_ipc_payload(
    buf: &str,
    tx: &mpsc::Sender<LaunchInput>,
    repaint_ctx: &Arc<Mutex<Option<egui::Context>>>,
) {
    let items = decode_ipc_payload(buf);
    let mut sent_any = false;
    for item in items {
        if tx.send(item).is_ok() {
            sent_any = true;
        }
    }
    if sent_any {
        if let Ok(guard) = repaint_ctx.lock() {
            if let Some(ref ctx) = *guard {
                ctx.request_repaint();
            }
        }
    }
}

/// Returns the per-user IPC endpoint path:
/// - **Linux:** `$XDG_RUNTIME_DIR/peercraft.sock`, falling back to `/tmp/peercraft-<uid>.sock`.
/// - **macOS:** `$XDG_RUNTIME_DIR/peercraft.sock`, falling back to `$TMPDIR/peercraft.sock`.
/// - **Windows:** `%LOCALAPPDATA%\PeerCraft\ipc.port`, falling back to `%TEMP%\PeerCraft\ipc.port`.
pub fn default_socket_path() -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(dir) = std::env::var_os("LOCALAPPDATA") {
            if !dir.is_empty() {
                return PathBuf::from(dir).join("PeerCraft").join("ipc.port");
            }
        }
        std::env::temp_dir().join("PeerCraft").join("ipc.port")
    }

    #[cfg(not(windows))]
    {
        if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR") {
            if !dir.is_empty() {
                return PathBuf::from(dir).join("peercraft.sock");
            }
        }
        #[cfg(all(unix, not(target_os = "macos")))]
        {
            let uid = fs::metadata("/proc/self").map(|m| m.uid()).unwrap_or(0);
            PathBuf::from(format!("/tmp/peercraft-{uid}.sock"))
        }
        #[cfg(any(target_os = "macos", not(unix)))]
        {
            std::env::temp_dir().join("peercraft.sock")
        }
    }
}

#[cfg(any(windows, test))]
fn try_forward_tcp(port_file: &Path, inputs: &[LaunchInput]) -> bool {
    let Ok(contents) = fs::read_to_string(port_file) else {
        return false;
    };
    let Ok(port) = contents.trim().parse::<u16>() else {
        return false;
    };
    if port == 0 {
        return false;
    }

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let Ok(mut stream) = TcpStream::connect_timeout(&addr, TCP_CONNECT_TIMEOUT) else {
        return false;
    };
    let _ = stream.set_write_timeout(Some(TCP_IO_TIMEOUT));
    let payload = encode_ipc_payload(inputs);
    if stream.write_all(payload.as_bytes()).is_err() {
        return false;
    }
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Write);
    true
}

#[cfg(any(windows, test))]
fn start_tcp_ipc_listener_raw(
    port_file: &Path,
    tx: mpsc::Sender<LaunchInput>,
    repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
) -> std::io::Result<u16> {
    if let Some(parent) = port_file.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let port = listener.local_addr()?.port();
    fs::write(port_file, format!("{port}\n"))?;

    let _ = thread::Builder::new()
        .name("peercraft-ipc".to_owned())
        .spawn(move || {
            for stream in listener.incoming().flatten() {
                let _ = stream.set_read_timeout(Some(TCP_IO_TIMEOUT));
                let mut buf = String::new();
                if stream.take(MAX_IPC_BYTES).read_to_string(&mut buf).is_ok() {
                    dispatch_ipc_payload(&buf, &tx, &repaint_ctx);
                }
            }
        });

    Ok(port)
}

/// Attempts to connect to an already-running PeerCraft instance and forward `inputs`.
/// Returns `true` if the payload was delivered (caller should exit with code 0).
#[cfg(unix)]
pub fn try_forward_to_running(socket_path: &Path, inputs: &[LaunchInput]) -> bool {
    let Ok(mut stream) = UnixStream::connect(socket_path) else {
        return false;
    };
    let payload = encode_ipc_payload(inputs);
    if stream.write_all(payload.as_bytes()).is_err() {
        return false;
    }
    let _ = stream.flush();
    true
}

#[cfg(windows)]
pub fn try_forward_to_running(port_file: &Path, inputs: &[LaunchInput]) -> bool {
    try_forward_tcp(port_file, inputs)
}

#[cfg(not(any(unix, windows)))]
pub fn try_forward_to_running(_socket_path: &Path, _inputs: &[LaunchInput]) -> bool {
    false
}

/// Removes any stale socket file, binds a [`UnixListener`], and spawns a background thread
/// that forwards received [`LaunchInput`]s into `tx` and wakes the UI via `repaint_ctx`.
#[cfg(unix)]
pub fn start_ipc_listener(
    socket_path: PathBuf,
    tx: mpsc::Sender<LaunchInput>,
    repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
) -> std::io::Result<IpcServerGuard> {
    if let Some(parent) = socket_path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let _ = fs::remove_file(&socket_path);
    let listener = UnixListener::bind(&socket_path)?;

    let _ = thread::Builder::new()
        .name("peercraft-ipc".to_owned())
        .spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut buf = String::new();
                if stream.take(MAX_IPC_BYTES).read_to_string(&mut buf).is_ok() {
                    dispatch_ipc_payload(&buf, &tx, &repaint_ctx);
                }
            }
        });

    Ok(IpcServerGuard {
        endpoint_path: socket_path,
    })
}

/// Binds a local `127.0.0.1` TCP listener, writes the bound port to `port_file`, and spawns
/// a background thread forwarding received [`LaunchInput`]s into `tx`.
#[cfg(windows)]
pub fn start_ipc_listener(
    port_file: PathBuf,
    tx: mpsc::Sender<LaunchInput>,
    repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
) -> std::io::Result<IpcServerGuard> {
    let port = start_tcp_ipc_listener_raw(&port_file, tx, repaint_ctx)?;
    Ok(IpcServerGuard {
        endpoint_path: port_file,
        port,
    })
}

#[cfg(not(any(unix, windows)))]
pub fn start_ipc_listener(
    _socket_path: PathBuf,
    _tx: mpsc::Sender<LaunchInput>,
    _repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
) -> std::io::Result<IpcServerGuard> {
    Ok(IpcServerGuard {})
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    fn unique_test_path(prefix: &str, ext: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        std::env::temp_dir().join(format!("{prefix}-{}-{nanos}.{ext}", std::process::id()))
    }

    #[cfg(unix)]
    #[test]
    fn unix_socket_ipc_forwards_magnet_and_torrent_paths_and_cleans_up() {
        let sock_path = unique_test_path("peercraft-ipc-unix-test", "sock");

        let (tx, rx) = mpsc::channel();
        let repaint_ctx = Arc::new(Mutex::new(None));
        let guard = start_ipc_listener(sock_path.clone(), tx, repaint_ctx).unwrap();
        assert!(sock_path.exists());

        let sent_inputs = vec![
            LaunchInput::Magnet(
                "magnet:?xt=urn:btih:ed0f013475535f19b5410d68fd20f627e4950b1f&dn=arch.iso"
                    .to_owned(),
            ),
            LaunchInput::TorrentFile(PathBuf::from("/tmp/some distro.torrent")),
        ];
        assert!(try_forward_to_running(&sock_path, &sent_inputs));

        let first = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let second = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(vec![first, second], sent_inputs);

        // Also verify empty-args PING forwards FocusOnly.
        assert!(try_forward_to_running(&sock_path, &[]));
        let ping = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(ping, LaunchInput::FocusOnly);

        drop(guard);
        assert!(
            !sock_path.exists(),
            "IpcServerGuard must remove socket file on drop"
        );
    }

    #[test]
    fn tcp_loopback_ipc_forwards_magnet_and_torrent_paths_and_cleans_up() {
        let port_file = unique_test_path("peercraft-ipc-tcp-test", "port");

        // Missing or stale port file must return false cleanly.
        assert!(!try_forward_tcp(&port_file, &[]));
        fs::write(&port_file, "1\n").unwrap();
        assert!(!try_forward_tcp(&port_file, &[]));

        let (tx, rx) = mpsc::channel();
        let repaint_ctx = Arc::new(Mutex::new(None));
        let port = start_tcp_ipc_listener_raw(&port_file, tx, repaint_ctx).unwrap();
        assert!(port > 0);
        assert!(port_file.exists());

        let sent_inputs = vec![
            LaunchInput::Magnet(
                "magnet:?xt=urn:btih:ed0f013475535f19b5410d68fd20f627e4950b1f&dn=ubuntu.iso"
                    .to_owned(),
            ),
            LaunchInput::TorrentFile(PathBuf::from("C:\\Downloads\\ubuntu.torrent")),
        ];
        assert!(try_forward_tcp(&port_file, &sent_inputs));

        let first = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let second = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(vec![first, second], sent_inputs);

        assert!(try_forward_tcp(&port_file, &[]));
        let ping = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(ping, LaunchInput::FocusOnly);

        remove_port_file_if_owned(&port_file, port);
        assert!(
            !port_file.exists(),
            "port file cleanup must remove file when owned by this instance"
        );
    }
}
