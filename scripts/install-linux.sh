#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PREFIX="${PREFIX:-$HOME/.local}"
BIN_DIR="$PREFIX/bin"
APPS_DIR="$PREFIX/share/applications"
ICONS_DIR="$PREFIX/share/icons/hicolor"
PIXMAPS_DIR="$PREFIX/share/pixmaps"

if [[ -x "$REPO_ROOT/target/release/bt-ui" ]]; then
    BIN_SRC="$REPO_ROOT/target/release/bt-ui"
elif [[ -x "$REPO_ROOT/peercraft" ]]; then
    BIN_SRC="$REPO_ROOT/peercraft"
else
    echo "error: release binary not found at $REPO_ROOT/target/release/bt-ui or $REPO_ROOT/peercraft" >&2
    echo "hint: build it first with: cargo build --release -p bt-ui" >&2
    exit 1
fi

install -Dm755 "$BIN_SRC" "$BIN_DIR/peercraft"

if [[ -x "$REPO_ROOT/target/release/peercraft-cli" ]]; then
    install -Dm755 "$REPO_ROOT/target/release/peercraft-cli" "$BIN_DIR/peercraft-cli"
elif [[ -x "$REPO_ROOT/peercraft-cli" ]]; then
    install -Dm755 "$REPO_ROOT/peercraft-cli" "$BIN_DIR/peercraft-cli"
fi

install -Dm644 "$REPO_ROOT/assets/icons/peercraft-128.png" "$ICONS_DIR/128x128/apps/peercraft.png"

for size in 16 32 48 64 256 512; do
    icon_src="$REPO_ROOT/assets/icons/peercraft-${size}.png"
    if [[ -f "$icon_src" ]]; then
        install -Dm644 "$icon_src" "$ICONS_DIR/${size}x${size}/apps/peercraft.png"
    fi
done

if [[ -f "$REPO_ROOT/assets/icons/peercraft-256.png" ]]; then
    install -Dm644 "$REPO_ROOT/assets/icons/peercraft-256.png" "$PIXMAPS_DIR/peercraft.png"
fi

if [[ -f "$REPO_ROOT/assets/geoip/geoip.bin" ]]; then
    install -Dm644 "$REPO_ROOT/assets/geoip/geoip.bin" "$PREFIX/share/peercraft/geoip.bin"
fi

mkdir -p "$APPS_DIR"
cat > "$APPS_DIR/peercraft.desktop" << EOF
[Desktop Entry]
Type=Application
Name=PeerCraft
GenericName=BitTorrent Client
Comment=Pure-Rust BitTorrent desktop client
Exec=$BIN_DIR/peercraft %U
Icon=peercraft
Terminal=false
Categories=Network;FileTransfer;P2P;
MimeType=application/x-bittorrent;x-scheme-handler/magnet;
StartupNotify=true
StartupWMClass=peercraft
EOF
chmod 644 "$APPS_DIR/peercraft.desktop"

if command -v update-desktop-database >/dev/null 2>&1; then
    update-desktop-database "$APPS_DIR" >/dev/null 2>&1 || true
fi

if command -v gtk-update-icon-cache >/dev/null 2>&1; then
    gtk-update-icon-cache -f -t "$ICONS_DIR" >/dev/null 2>&1 || true
fi

# Clear KDE Plasma icon cache so updated hicolor icons appear immediately.
CACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}"
rm -f "$CACHE_DIR/icon-cache.kcache" "$HOME/.cache/icon-cache.kcache"

if command -v kbuildsycoca6 >/dev/null 2>&1; then
    kbuildsycoca6 --noincremental >/dev/null 2>&1 || true
elif command -v kbuildsycoca5 >/dev/null 2>&1; then
    kbuildsycoca5 --noincremental >/dev/null 2>&1 || true
fi

echo "Installed PeerCraft to $BIN_DIR/peercraft and $APPS_DIR/peercraft.desktop"
