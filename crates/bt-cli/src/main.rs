use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use bt_core::{EngineCommand, EngineEvent, FileMode, Metainfo, TorrentStatus};
use bt_engine::TorrentEngine;
use tokio::sync::broadcast::error::RecvError;

#[derive(Debug, PartialEq, Eq)]
enum CliCommand {
    Inspect {
        torrent_path: PathBuf,
    },
    Download {
        torrent_path: PathBuf,
        out_dir: PathBuf,
        port: u16,
    },
    Help,
}

fn parse_args<I>(args: I) -> Result<CliCommand, String>
where
    I: IntoIterator<Item = String>,
{
    let mut iter = args.into_iter();
    let _bin = iter.next();
    let Some(subcmd) = iter.next() else {
        return Ok(CliCommand::Help);
    };

    match subcmd.as_str() {
        "-h" | "--help" | "help" => Ok(CliCommand::Help),
        "inspect" => {
            let path = iter
                .next()
                .ok_or_else(|| "missing <file.torrent> path for `inspect`".to_owned())?;
            Ok(CliCommand::Inspect {
                torrent_path: PathBuf::from(path),
            })
        }
        "download" => {
            let path = iter
                .next()
                .ok_or_else(|| "missing <file.torrent> path for `download`".to_owned())?;
            let mut out_dir = PathBuf::from("./downloads");
            let mut port: u16 = 6881;

            while let Some(flag) = iter.next() {
                match flag.as_str() {
                    "--out" | "-o" => {
                        let val = iter
                            .next()
                            .ok_or_else(|| format!("missing directory after `{flag}`"))?;
                        out_dir = PathBuf::from(val);
                    }
                    "--port" | "-p" => {
                        let val = iter
                            .next()
                            .ok_or_else(|| format!("missing port number after `{flag}`"))?;
                        port = val
                            .parse::<u16>()
                            .map_err(|_| format!("invalid port number: `{val}`"))?;
                    }
                    other => return Err(format!("unknown argument: `{other}`")),
                }
            }

            Ok(CliCommand::Download {
                torrent_path: PathBuf::from(path),
                out_dir,
                port,
            })
        }
        other => Err(format!("unknown subcommand: `{other}`")),
    }
}

fn print_usage() {
    println!("PeerCraft CLI");
    println!();
    println!("USAGE:");
    println!("  peercraft-cli inspect <file.torrent>");
    println!("  peercraft-cli download <file.torrent> [--out <dir>] [--port <u16>]");
}

fn run_inspect(path: &Path) -> Result<(), String> {
    let bytes = fs::read(path).map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let meta = Metainfo::from_bytes(&bytes).map_err(|e| format!("invalid .torrent: {e}"))?;

    println!("Name:         {}", meta.info.name);
    println!("Info-Hash:    {}", meta.info_hash);
    println!("Total Size:   {} bytes", meta.total_length());
    println!("Piece Length: {} bytes", meta.info.piece_length);
    println!("Pieces:       {}", meta.num_pieces());
    println!("Private:      {}", meta.info.private);

    let tiers = meta.tracker_tiers();
    println!("Trackers ({} tier(s)):", tiers.len());
    for (i, tier) in tiers.iter().enumerate() {
        for url in tier {
            println!("  [tier {i}] {url}");
        }
    }

    match &meta.info.mode {
        FileMode::SingleFile { length } => {
            println!("Files (1):");
            println!("  {} ({length} bytes)", meta.info.name);
        }
        FileMode::MultiFile { files } => {
            println!("Files ({}):", files.len());
            for f in files {
                println!("  {} ({} bytes)", f.path.join("/"), f.length);
            }
        }
    }

    Ok(())
}

async fn run_download(path: &Path, out_dir: PathBuf, port: u16) -> Result<(), String> {
    let bytes = fs::read(path).map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let meta = Metainfo::from_bytes(&bytes).map_err(|e| format!("invalid .torrent: {e}"))?;
    let total_pieces = meta.num_pieces();

    println!(
        "Starting download: {} ({} bytes, {} pieces)",
        meta.info.name,
        meta.total_length(),
        total_pieces
    );
    println!("Info-Hash:  {}", meta.info_hash);
    println!("Output Dir: {}", out_dir.display());

    let engine = TorrentEngine::spawn(port);
    let mut events = engine.subscribe_events();
    let mut snapshots = engine.snapshots();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes,
            download_dir: out_dir,
        })
        .await
        .map_err(|e| format!("failed to submit torrent to engine: {e}"))?;

    let mut verified_pieces = 0usize;

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                eprintln!("\n[cli] interrupted (Ctrl+C), shutting down...");
                break;
            }
            ev = events.recv() => {
                match ev {
                    Ok(EngineEvent::TorrentAdded(hash)) => {
                        println!("[engine] added torrent {hash}");
                    }
                    Ok(EngineEvent::PieceVerified { piece_index, .. }) => {
                        verified_pieces += 1;
                        println!(
                            "[piece] verified #{piece_index} ({verified_pieces}/{total_pieces})"
                        );
                    }
                    Ok(EngineEvent::StatusChanged { status, .. }) => {
                        println!("[status] {status:?}");
                        if status == TorrentStatus::Seeding {
                            println!("Download complete!");
                            break;
                        }
                    }
                    Ok(EngineEvent::TorrentCompleted { name, save_dir, .. }) => {
                        println!("[completed] '{name}' saved to {}", save_dir.display());
                    }
                    Ok(EngineEvent::Error { message, .. }) => {
                        eprintln!("[warn] {message}");
                    }
                    Ok(EngineEvent::Log { message, .. }) => {
                        println!("{message}");
                    }
                    Ok(EngineEvent::TorrentRemoved(_)) => break,
                    Err(RecvError::Lagged(skipped)) => {
                        eprintln!("[warn] skipped {skipped} engine events");
                    }
                    Err(RecvError::Closed) => break,
                }
            }
            changed = snapshots.changed() => {
                if changed.is_err() {
                    break;
                }
                let snap = snapshots.borrow().clone();
                if let Some(t) = snap.torrents.first() {
                    println!(
                        "[progress] {:.1}% ({}/{} bytes) | peers: {} | {:?}",
                        t.progress * 100.0,
                        t.downloaded_bytes,
                        t.total_bytes,
                        t.connected_peers,
                        t.status
                    );
                }
            }
        }
    }

    let _ = engine.shutdown_with_timeout(Duration::from_secs(2)).await;
    Ok(())
}

fn main() -> ExitCode {
    let cmd = match parse_args(env::args()) {
        Ok(c) => c,
        Err(msg) => {
            eprintln!("error: {msg}\n");
            print_usage();
            return ExitCode::FAILURE;
        }
    };

    let result = match cmd {
        CliCommand::Help => {
            print_usage();
            Ok(())
        }
        CliCommand::Inspect { torrent_path } => run_inspect(&torrent_path),
        CliCommand::Download {
            torrent_path,
            out_dir,
            port,
        } => match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => {
                let res = rt.block_on(run_download(&torrent_path, out_dir, port));
                rt.shutdown_timeout(Duration::from_secs(2));
                res
            }
            Err(err) => Err(format!("failed to start async runtime: {err}")),
        },
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_inspect_and_download_args() {
        let cmd = parse_args(["peercraft-cli".into(), "inspect".into(), "a.torrent".into()])
            .expect("inspect args");
        assert_eq!(
            cmd,
            CliCommand::Inspect {
                torrent_path: PathBuf::from("a.torrent")
            }
        );

        let cmd = parse_args([
            "peercraft-cli".into(),
            "download".into(),
            "a.torrent".into(),
            "--out".into(),
            "/tmp/out".into(),
            "-p".into(),
            "7000".into(),
        ])
        .expect("download args");
        assert_eq!(
            cmd,
            CliCommand::Download {
                torrent_path: PathBuf::from("a.torrent"),
                out_dir: PathBuf::from("/tmp/out"),
                port: 7000,
            }
        );
    }
}
