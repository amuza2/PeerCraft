#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA_HOME="${XDG_DATA_HOME:-$HOME/.local/share}"
ICONS_DIR="$DATA_HOME/icons/hicolor"
APPS_DIR="$DATA_HOME/applications"

for size in 16 32 48 64 128 256 512; do
    dest_dir="$ICONS_DIR/${size}x${size}/apps"
    mkdir -p "$dest_dir"
    cp "$REPO_ROOT/assets/icons/peercraft-${size}.png" "$dest_dir/peercraft.png"
done

mkdir -p "$APPS_DIR"
cp "$REPO_ROOT/assets/peercraft.desktop" "$APPS_DIR/peercraft.desktop"

if command -v gtk-update-icon-cache >/dev/null 2>&1; then
    gtk-update-icon-cache -f -t "$ICONS_DIR" >/dev/null 2>&1 || true
fi

if command -v update-desktop-database >/dev/null 2>&1; then
    update-desktop-database "$APPS_DIR" >/dev/null 2>&1 || true
fi

echo "Installed PeerCraft icons to $ICONS_DIR and desktop entry to $APPS_DIR/peercraft.desktop"
