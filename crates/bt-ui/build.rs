//! Build script for `bt-ui`: embeds the PeerCraft `.ico` and executable metadata on Windows.

fn main() {
    #[cfg(windows)]
    {
        if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
            println!("cargo:rerun-if-changed=../../assets/icons/peercraft.ico");
            let mut res = winres::WindowsResource::new();
            res.set_icon("../../assets/icons/peercraft.ico");
            res.set("ProductName", "PeerCraft");
            res.set("FileDescription", "PeerCraft BitTorrent Client");
            res.set("OriginalFilename", "peercraft.exe");
            res.set("InternalName", "peercraft");
            if let Err(err) = res.compile() {
                println!("cargo:warning=failed to embed Windows icon resource: {err}");
            }
        }
    }
}
