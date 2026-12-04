//! Cross-platform native system tray and desktop notifications.
//!
//! - **Linux:** StatusNotifierItem via `ksni` and D-Bus notifications via `notify-rust`.
//! - **Windows & macOS:** Native system tray / menu bar status item via `tray-icon` + `muda`
//!   (initialized on the main UI thread) and native notifications via `notify-rust`.

use std::sync::mpsc;

/// Cross-platform application / bundle identifier for native desktop notifications
/// (macOS bundle ID & Windows AppUserModelID).
pub const NOTIFICATION_APP_ID: &str = "com.dzdevelopers.peercraft";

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

/// Dispatches a non-blocking desktop notification when a torrent finishes downloading.
///
/// Always runs on a detached worker thread off the UI and engine loops and handles OS
/// notification permission or registration errors gracefully without panicking.
pub fn send_completion_notification(name: String, err_tx: Option<mpsc::Sender<String>>) {
    #[cfg(any(target_os = "linux", target_os = "windows", target_os = "macos"))]
    {
        let _ = std::thread::Builder::new()
            .name("peercraft-notify".to_owned())
            .spawn(move || {
                #[cfg(target_os = "linux")]
                {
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
                }

                #[cfg(target_os = "macos")]
                {
                    static MACOS_APP_INIT: std::sync::Once = std::sync::Once::new();
                    MACOS_APP_INIT.call_once(|| {
                        // Best-effort bundle identifier setup; unbundled dev runs (`cargo run`)
                        // or missing notification permissions fall back cleanly without panicking.
                        let _ = notify_rust::set_application(NOTIFICATION_APP_ID);
                    });
                    if let Err(err) = notify_rust::Notification::new()
                        .appname("PeerCraft")
                        .summary("Download Complete")
                        .body(&name)
                        .show()
                    {
                        if let Some(tx) = err_tx {
                            let _ = tx.send(format!("[notify] macOS notification failed: {err}"));
                        }
                    }
                }

                #[cfg(target_os = "windows")]
                {
                    let primary = notify_rust::Notification::new()
                        .appname("PeerCraft")
                        .app_id(NOTIFICATION_APP_ID)
                        .summary("Download Complete")
                        .body(&name)
                        .show();
                    if let Err(first_err) = primary {
                        // Portable/unregistered Windows builds may lack a registered AUMID;
                        // retry with the crate's default fallback before reporting an error.
                        if let Err(fallback_err) = notify_rust::Notification::new()
                            .appname("PeerCraft")
                            .summary("Download Complete")
                            .body(&name)
                            .show()
                        {
                            if let Some(tx) = err_tx {
                                let _ = tx.send(format!(
                                    "[notify] Windows notification failed: {first_err} (fallback: {fallback_err})"
                                ));
                            }
                        }
                    }
                }
            });
    }

    #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
    {
        let _ = (name, err_tx);
    }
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
        icons: Vec<Icon>,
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

        fn icon_name(&self) -> String {
            if self.icons.is_empty() {
                crate::APP_ID.to_owned()
            } else {
                String::new()
            }
        }

        fn icon_pixmap(&self) -> Vec<Icon> {
            self.icons.clone()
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

            let mut icons: Vec<Icon> = crate::tray_icon_pixmaps()
                .into_iter()
                .map(|(w, h, rgba)| Icon {
                    width: w as i32,
                    height: h as i32,
                    data: rgba_to_argb32(&rgba),
                })
                .collect();
            if icons.is_empty() {
                if let Some((w, h, rgba)) = icon_rgba {
                    icons.push(Icon {
                        width: w as i32,
                        height: h as i32,
                        data: rgba_to_argb32(&rgba),
                    });
                }
            }

            let tray = PeercraftTray {
                cmd_tx,
                repaint_ctx,
                icons,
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
}

#[cfg(any(target_os = "windows", target_os = "macos"))]
mod platform {
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{mpsc, Arc, Mutex};

    use muda::{Menu, MenuEvent, MenuItem, PredefinedMenuItem};
    use tray_icon::{Icon, TrayIcon, TrayIconBuilder};
    #[cfg(target_os = "windows")]
    use tray_icon::{MouseButton, MouseButtonState, TrayIconEvent};

    use super::TrayCommand;

    fn emit(
        cmd_tx: &Arc<Mutex<mpsc::Sender<TrayCommand>>>,
        repaint_ctx: &Arc<Mutex<Option<egui::Context>>>,
        cmd: TrayCommand,
    ) {
        if let Ok(tx) = cmd_tx.lock() {
            let _ = tx.send(cmd);
        }
        if let Ok(guard) = repaint_ctx.lock() {
            if let Some(ref ctx) = *guard {
                ctx.request_repaint();
            }
        }
    }

    /// Handle to the native Windows/macOS system tray icon initialized on the main UI thread.
    pub struct TrayController {
        tray: RefCell<Option<TrayIcon>>,
        toggle_item: MenuItem,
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

            let toggle_item = MenuItem::with_id("peercraft.toggle", "Hide PeerCraft", true, None);
            let resume_item = MenuItem::with_id("peercraft.resume_all", "Resume All", true, None);
            let pause_item = MenuItem::with_id("peercraft.pause_all", "Pause All", true, None);
            let quit_item = MenuItem::with_id("peercraft.quit", "Quit", true, None);
            let sep_top = PredefinedMenuItem::separator();
            let sep_bottom = PredefinedMenuItem::separator();

            let menu = Menu::new();
            if menu
                .append_items(&[
                    &toggle_item,
                    &sep_top,
                    &resume_item,
                    &pause_item,
                    &sep_bottom,
                    &quit_item,
                ])
                .is_err()
            {
                return (None, cmd_rx);
            }

            let initial_tooltip = "PeerCraft — ↓ 0 B/s / ↑ 0 B/s".to_owned();
            let mut builder = TrayIconBuilder::new()
                .with_id(crate::APP_ID)
                .with_tooltip(&initial_tooltip)
                .with_menu(Box::new(menu));

            #[cfg(target_os = "windows")]
            {
                // Left-click restores the window directly; right-click opens the context menu.
                builder = builder.with_menu_on_left_click(false);
            }
            #[cfg(target_os = "macos")]
            {
                // Standard macOS menu bar behavior: clicking opens the status item menu.
                builder = builder.with_menu_on_left_click(true);
            }

            let resolved_icon = icon_rgba
                .and_then(|(w, h, rgba)| Icon::from_rgba(rgba, w, h).ok())
                .or_else(|| {
                    crate::tray_icon_rgba()
                        .and_then(|(w, h, rgba)| Icon::from_rgba(rgba, w, h).ok())
                });
            if let Some(icon) = resolved_icon {
                builder = builder.with_icon(icon);
            }

            let Ok(tray) = builder.build() else {
                return (None, cmd_rx);
            };

            let shared_tx = Arc::new(Mutex::new(cmd_tx));

            let toggle_id = toggle_item.id().clone();
            let resume_id = resume_item.id().clone();
            let pause_id = pause_item.id().clone();
            let quit_id = quit_item.id().clone();

            let menu_tx = Arc::clone(&shared_tx);
            let menu_ctx = Arc::clone(&repaint_ctx);
            let _ = MenuEvent::set_event_handler(Some(Arc::new(move |event: MenuEvent| {
                let cmd = if event.id == toggle_id {
                    Some(TrayCommand::ToggleVisibility)
                } else if event.id == resume_id {
                    Some(TrayCommand::ResumeAll)
                } else if event.id == pause_id {
                    Some(TrayCommand::PauseAll)
                } else if event.id == quit_id {
                    Some(TrayCommand::Quit)
                } else {
                    None
                };
                if let Some(cmd) = cmd {
                    emit(&menu_tx, &menu_ctx, cmd);
                }
            })));

            #[cfg(target_os = "windows")]
            {
                let tray_tx = Arc::clone(&shared_tx);
                let tray_ctx = Arc::clone(&repaint_ctx);
                TrayIconEvent::set_event_handler(Some(move |event: TrayIconEvent| match event {
                    TrayIconEvent::Click {
                        button: MouseButton::Left,
                        button_state: MouseButtonState::Up,
                        ..
                    }
                    | TrayIconEvent::DoubleClick {
                        button: MouseButton::Left,
                        ..
                    } => {
                        emit(&tray_tx, &tray_ctx, TrayCommand::ShowWindow);
                    }
                    _ => {}
                }));
            }

            (
                Some(Self {
                    tray: RefCell::new(Some(tray)),
                    toggle_item,
                    running: Arc::new(AtomicBool::new(true)),
                    last_tooltip: initial_tooltip,
                    last_hidden: false,
                }),
                cmd_rx,
            )
        }

        pub fn is_running(&self) -> bool {
            self.running.load(Ordering::Relaxed)
        }

        pub fn update_tooltip(&mut self, tooltip: String) {
            if tooltip != self.last_tooltip {
                self.last_tooltip = tooltip.clone();
                if let Ok(slot) = self.tray.try_borrow() {
                    if let Some(ref tray) = *slot {
                        let _ = tray.set_tooltip(Some(tooltip));
                    }
                }
            }
        }

        pub fn set_window_hidden(&mut self, hidden: bool) {
            if hidden != self.last_hidden {
                self.last_hidden = hidden;
                let label = if hidden {
                    "Show PeerCraft"
                } else {
                    "Hide PeerCraft"
                };
                self.toggle_item.set_text(label);
            }
        }

        pub fn shutdown(&self) {
            self.running.store(false, Ordering::Relaxed);
            #[cfg(target_os = "windows")]
            TrayIconEvent::set_event_handler::<fn(TrayIconEvent)>(None);
            let _ = MenuEvent::set_event_handler(None);
            if let Ok(mut slot) = self.tray.try_borrow_mut() {
                if let Some(tray) = slot.take() {
                    let _ = tray.set_visible(false);
                    drop(tray);
                }
            }
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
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
}

pub use platform::TrayController;

#[cfg(test)]
mod tests {
    use super::{rgba_to_argb32, NOTIFICATION_APP_ID};

    #[test]
    fn rgba_to_argb32_swizzles_pixels_correctly() {
        let rgba = [0x11, 0x22, 0x33, 0xFF, 0xAA, 0xBB, 0xCC, 0x80];
        let argb = rgba_to_argb32(&rgba);
        assert_eq!(argb, vec![0xFF, 0x11, 0x22, 0x33, 0x80, 0xAA, 0xBB, 0xCC]);
        assert_eq!(NOTIFICATION_APP_ID, "com.dzdevelopers.peercraft");
    }
}
