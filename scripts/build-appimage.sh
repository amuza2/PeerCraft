#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

default_version() {
    if [[ -n "${GITHUB_REF_NAME:-}" ]]; then
        printf '%s\n' "$GITHUB_REF_NAME"
        return
    fi
    local ver
    ver="$(awk -F'"' '/^version *= *"/ { print $2; exit }' "$REPO_ROOT/Cargo.toml" || true)"
    if [[ -n "$ver" ]]; then
        printf 'v%s\n' "$ver"
    else
        printf '%s\n' "v0.1.0"
    fi
}

VERSION="${1:-$(default_version)}"
OUTPUT="${2:-PeerCraft-${VERSION}-x86_64.AppImage}"

APPDIR="$REPO_ROOT/target/AppDir"
TOOLS_DIR="$REPO_ROOT/target/tools"
LINUXDEPLOY="$TOOLS_DIR/linuxdeploy-x86_64.AppImage"
LINUXDEPLOY_URL="https://github.com/linuxdeploy/linuxdeploy/releases/download/continuous/linuxdeploy-x86_64.AppImage"

UI_BIN="$REPO_ROOT/target/release/bt-ui"
if [[ ! -x "$UI_BIN" ]]; then
    echo "error: release binary not found at $UI_BIN" >&2
    echo "hint: build it first with: cargo build --release --workspace" >&2
    exit 1
fi

rm -rf "$APPDIR"
install -Dm755 "$UI_BIN" "$APPDIR/usr/bin/peercraft"

if [[ -x "$REPO_ROOT/target/release/peercraft-cli" ]]; then
    install -Dm755 "$REPO_ROOT/target/release/peercraft-cli" "$APPDIR/usr/bin/peercraft-cli"
elif [[ -x "$REPO_ROOT/target/release/bt-cli" ]]; then
    install -Dm755 "$REPO_ROOT/target/release/bt-cli" "$APPDIR/usr/bin/peercraft-cli"
fi

install -Dm644 \
    "$REPO_ROOT/assets/icons/peercraft-128.png" \
    "$APPDIR/usr/share/icons/hicolor/128x128/apps/peercraft.png"

for size in 16 32 48 64 256 512; do
    icon_src="$REPO_ROOT/assets/icons/peercraft-${size}.png"
    if [[ -f "$icon_src" ]]; then
        install -Dm644 "$icon_src" "$APPDIR/usr/share/icons/hicolor/${size}x${size}/apps/peercraft.png"
    fi
done

if [[ -f "$REPO_ROOT/assets/geoip/geoip.bin" ]]; then
    install -Dm644 "$REPO_ROOT/assets/geoip/geoip.bin" "$APPDIR/usr/share/peercraft/geoip.bin"
fi

mkdir -p "$APPDIR/usr/share/applications"
cat > "$APPDIR/usr/share/applications/peercraft.desktop" << 'EOF'
[Desktop Entry]
Type=Application
Name=PeerCraft
GenericName=BitTorrent Client
Comment=Pure-Rust BitTorrent desktop client
Exec=peercraft %U
Icon=peercraft
Terminal=false
Categories=Network;FileTransfer;P2P;
MimeType=application/x-bittorrent;x-scheme-handler/magnet;
StartupNotify=true
StartupWMClass=peercraft
EOF
chmod 644 "$APPDIR/usr/share/applications/peercraft.desktop"

mkdir -p "$TOOLS_DIR"
if [[ ! -f "$LINUXDEPLOY" ]]; then
    echo "Downloading linuxdeploy-x86_64.AppImage..."
    curl -fsSL "$LINUXDEPLOY_URL" -o "${LINUXDEPLOY}.tmp"
    mv "${LINUXDEPLOY}.tmp" "$LINUXDEPLOY"
fi
chmod +x "$LINUXDEPLOY"

APPIMAGE_EXTRACT_AND_RUN=1 \
ARCH=x86_64 \
NO_STRIP=1 \
LDAI_OUTPUT="$OUTPUT" \
"$LINUXDEPLOY" \
    --appimage-extract-and-run \
    --appdir "$APPDIR" \
    --output appimage

echo "Built AppImage: $OUTPUT"
