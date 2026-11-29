//! Single-instance Unix domain socket IPC for forwarding `%U` CLI arguments
//! (`magnet:` URIs and `.torrent` file paths) into an already-running Peercraft window.

use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};

use bt_ui::launch::LaunchInput;

#[cfg(unix)]
use std::fs;
#[cfg(unix)]
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};
#[cfg(unix)]
use std::thread;

#[cfg(unix)]
use bt_ui::launch::{decode_ipc_payload, encode_ipc_payload};

#[cfg(unix)]
const MAX_IPC_BYTES: u64 = 64 * 1024;

/// Guard that removes the Unix socket file when the primary Peercraft instance exits cleanly.
pub struct IpcServerGuard {
    #[cfg(unix)]
    socket_path: PathBuf,
}

impl Drop for IpcServerGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            let _ = fs::remove_file(&self.socket_path);
        }
    }
}

/// Returns the per-user Unix socket path: `$XDG_RUNTIME_DIR/peercraft.sock`,
/// falling back to `/tmp/peercraft-<uid>.sock`.
pub fn default_socket_path() -> PathBuf {
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        if !dir.is_empty() {
            return PathBuf::from(dir).join("peercraft.sock");
        }
    }
    #[cfg(unix)]
    {
        let uid = fs::metadata("/proc/self").map(|m| m.uid()).unwrap_or(0);
        PathBuf::from(format!("/tmp/peercraft-{uid}.sock"))
    }
    #[cfg(not(unix))]
    {
        std::env::temp_dir().join("peercraft.sock")
    }
}

/// Attempts to connect to an already-running Peercraft instance and forward `inputs`.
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

#[cfg(not(unix))]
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

    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut buf = String::new();
            if stream.take(MAX_IPC_BYTES).read_to_string(&mut buf).is_ok() {
                let items = decode_ipc_payload(&buf);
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
        }
    });

    Ok(IpcServerGuard { socket_path })
}

#[cfg(not(unix))]
pub fn start_ipc_listener(
    _socket_path: PathBuf,
    _tx: mpsc::Sender<LaunchInput>,
    _repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
) -> std::io::Result<IpcServerGuard> {
    Ok(IpcServerGuard {})
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    #[test]
    fn unix_socket_ipc_forwards_magnet_and_torrent_paths_and_cleans_up() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let sock_path = std::env::temp_dir().join(format!(
            "peercraft-ipc-test-{}-{nanos}.sock",
            std::process::id()
        ));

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
}
