//! Native Linux StatusNotifierItem system tray (`ksni`) and desktop notifications (`notify-rust`).

/// Commands sent from the system tray icon/menu to the main `eframe` UI loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayCommand {
    /// Primary tray click: show, unminimize, and focus the main window.
    ShowWindow,
    /// Menu item: toggle main window visibility.
    ToggleVisibility,
    /// Menu item: start/resume all stopped or paused torrents.
    ResumeAll,
    /// Menu item: pause/stop active torrents.
    PauseAll,
    /// Menu item: flush session and quit PeerCraft cleanly.
    Quit,
}

/// Converts RGBA8888 pixel data into StatusNotifierItem ARGB32 (network byte order) pixmap bytes.
pub fn rgba_to_argb32(rgba: &[u8]) -> Vec<u8> {
    let mut argb = Vec::with_capacity(rgba.len());
    for px in rgba.as_chunks::<4>().0 {
        // [R, G, B, A] -> [A, R, G, B]
        argb.push(px[3]);
        argb.push(px[0]);
        argb.push(px[1]);
        argb.push(px[2]);
    }
    argb
}

#[cfg(target_os = "linux")]
mod platform {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{mpsc, Arc, Mutex};

    use ksni::menu::StandardItem;
    use ksni::{Icon, MenuItem, ToolTip, Tray, TrayMethods};
    use tokio::sync::mpsc as tokio_mpsc;

    use super::{rgba_to_argb32, TrayCommand};

    enum TrayUpdate {
        Tooltip(String),
        WindowHidden(bool),
        Shutdown,
    }

    struct PeercraftTray {
        cmd_tx: mpsc::Sender<TrayCommand>,
        repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
        icon: Option<Icon>,
        tooltip: String,
        window_hidden: bool,
    }

    impl PeercraftTray {
        fn emit(&self, cmd: TrayCommand) {
            let _ = self.cmd_tx.send(cmd);
            if let Ok(guard) = self.repaint_ctx.lock() {
                if let Some(ref ctx) = *guard {
                    ctx.request_repaint();
                }
            }
        }
    }

    impl Tray for PeercraftTray {
        fn id(&self) -> String {
            crate::APP_ID.to_owned()
        }

        fn title(&self) -> String {
            "PeerCraft".to_owned()
        }

        fn icon_pixmap(&self) -> Vec<Icon> {
            self.icon.iter().cloned().collect()
        }

        fn tool_tip(&self) -> ToolTip {
            ToolTip {
                title: "PeerCraft".to_owned(),
                description: self.tooltip.clone(),
                ..ToolTip::default()
            }
        }

        fn activate(&mut self, _x: i32, _y: i32) {
            self.emit(TrayCommand::ShowWindow);
        }

        fn menu(&self) -> Vec<MenuItem<Self>> {
            let toggle_label = if self.window_hidden {
                "Show PeerCraft"
            } else {
                "Hide PeerCraft"
            };
            vec![
                StandardItem {
                    label: toggle_label.to_owned(),
                    activate: Box::new(|this: &mut Self| this.emit(TrayCommand::ToggleVisibility)),
                    ..StandardItem::default()
                }
                .into(),
                MenuItem::Separator,
                StandardItem {
                    label: "Resume All".to_owned(),
                    activate: Box::new(|this: &mut Self| this.emit(TrayCommand::ResumeAll)),
                    ..StandardItem::default()
                }
                .into(),
                StandardItem {
                    label: "Pause All".to_owned(),
                    activate: Box::new(|this: &mut Self| this.emit(TrayCommand::PauseAll)),
                    ..StandardItem::default()
                }
                .into(),
                MenuItem::Separator,
                StandardItem {
                    label: "Quit".to_owned(),
                    activate: Box::new(|this: &mut Self| this.emit(TrayCommand::Quit)),
                    ..StandardItem::default()
                }
                .into(),
            ]
        }
    }

    /// Handle to the background Linux StatusNotifierItem tray service.
    pub struct TrayController {
        update_tx: tokio_mpsc::UnboundedSender<TrayUpdate>,
        running: Arc<AtomicBool>,
        last_tooltip: String,
        last_hidden: bool,
    }

    impl TrayController {
        pub fn spawn(
            repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
            icon_rgba: Option<(u32, u32, Vec<u8>)>,
        ) -> (Option<Self>, mpsc::Receiver<TrayCommand>) {
            let (cmd_tx, cmd_rx) = mpsc::channel();
            let (update_tx, mut update_rx) = tokio_mpsc::unbounded_channel();
            let running = Arc::new(AtomicBool::new(false));
            let running_bg = Arc::clone(&running);

            let icon = icon_rgba.map(|(w, h, rgba)| Icon {
                width: w as i32,
                height: h as i32,
                data: rgba_to_argb32(&rgba),
            });

            let tray = PeercraftTray {
                cmd_tx,
                repaint_ctx,
                icon,
                tooltip: "PeerCraft — ↓ 0 B/s / ↑ 0 B/s".to_owned(),
                window_hidden: false,
            };

            let spawn_res = std::thread::Builder::new()
                .name("peercraft-tray".to_owned())
                .spawn(move || {
                    let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    else {
                        return;
                    };
                    rt.block_on(async move {
                        let Ok(handle) = tray.spawn().await else {
                            return;
                        };
                        running_bg.store(true, Ordering::Relaxed);
                        while let Some(msg) = update_rx.recv().await {
                            match msg {
                                TrayUpdate::Tooltip(text) => {
                                    let _ = handle
                                        .update(|t| {
                                            t.tooltip = text;
                                        })
                                        .await;
                                }
                                TrayUpdate::WindowHidden(hidden) => {
                                    let _ = handle
                                        .update(|t| {
                                            t.window_hidden = hidden;
                                        })
                                        .await;
                                }
                                TrayUpdate::Shutdown => {
                                    let _ = handle.shutdown().await;
                                    break;
                                }
                            }
                        }
                        running_bg.store(false, Ordering::Relaxed);
                    });
                });

            match spawn_res {
                Ok(_) => (
                    Some(Self {
                        update_tx,
                        running,
                        last_tooltip: String::new(),
                        last_hidden: false,
                    }),
                    cmd_rx,
                ),
                Err(_) => (None, cmd_rx),
            }
        }

        pub fn is_running(&self) -> bool {
            self.running.load(Ordering::Relaxed)
        }

        pub fn update_tooltip(&mut self, tooltip: String) {
            if tooltip != self.last_tooltip {
                self.last_tooltip = tooltip.clone();
                let _ = self.update_tx.send(TrayUpdate::Tooltip(tooltip));
            }
        }

        pub fn set_window_hidden(&mut self, hidden: bool) {
            if hidden != self.last_hidden {
                self.last_hidden = hidden;
                let _ = self.update_tx.send(TrayUpdate::WindowHidden(hidden));
            }
        }

        pub fn shutdown(&self) {
            let _ = self.update_tx.send(TrayUpdate::Shutdown);
        }
    }

    pub fn send_completion_notification(name: String, err_tx: Option<mpsc::Sender<String>>) {
        let _ = std::thread::Builder::new()
            .name("peercraft-notify".to_owned())
            .spawn(move || {
                if let Err(err) = notify_rust::Notification::new()
                    .appname("PeerCraft")
                    .summary("Download Complete")
                    .body(&name)
                    .show()
                {
                    if let Some(tx) = err_tx {
                        let _ = tx.send(format!("[notify] D-Bus notification failed: {err}"));
                    }
                }
            });
    }
}

#[cfg(not(target_os = "linux"))]
mod platform {
    use std::sync::{mpsc, Arc, Mutex};

    use super::TrayCommand;

    pub struct TrayController;

    impl TrayController {
        pub fn spawn(
            _repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
            _icon_rgba: Option<(u32, u32, Vec<u8>)>,
        ) -> (Option<Self>, mpsc::Receiver<TrayCommand>) {
            let (_tx, rx) = mpsc::channel();
            (None, rx)
        }

        pub fn is_running(&self) -> bool {
            false
        }

        pub fn update_tooltip(&mut self, _tooltip: String) {}

        pub fn set_window_hidden(&mut self, _hidden: bool) {}

        pub fn shutdown(&self) {}
    }

    pub fn send_completion_notification(_name: String, _err_tx: Option<mpsc::Sender<String>>) {}
}

pub use platform::{send_completion_notification, TrayController};

#[cfg(test)]
mod tests {
    use super::rgba_to_argb32;

    #[test]
    fn rgba_to_argb32_swizzles_pixels_correctly() {
        let rgba = [0x11, 0x22, 0x33, 0xFF, 0xAA, 0xBB, 0xCC, 0x80];
        let argb = rgba_to_argb32(&rgba);
        assert_eq!(argb, vec![0xFF, 0x11, 0x22, 0x33, 0x80, 0xAA, 0xBB, 0xCC]);
    }
}
