//! Discord Rich Presence using the app ID embedded at build time. The IPC
//! implementation uses only serde_json and the platform's local pipe/socket.
use std::{
    io::{Read, Write},
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

#[cfg(windows)]
use std::fs::OpenOptions;
#[cfg(target_os = "linux")]
use std::os::unix::net::UnixStream;
#[cfg(target_os = "linux")]
use std::path::PathBuf;

trait ReadWrite: Read + Write {}
impl<T: Read + Write> ReadWrite for T {}

struct Ipc(Box<dyn ReadWrite + Send>);

impl Ipc {
    fn connect(client_id: &str) -> std::io::Result<Self> {
        #[cfg(windows)]
        let mut connection = (0..10).find_map(|index| {
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(format!(r"\\?\pipe\discord-ipc-{index}"))
                .ok()
        });
        #[cfg(target_os = "linux")]
        let mut connection = linux_paths()
            .into_iter()
            .find_map(|path| UnixStream::connect(path).ok());

        let connection = connection.take().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::NotFound, "Discord IPC unavailable")
        })?;
        #[cfg(target_os = "linux")]
        connection.set_read_timeout(Some(Duration::from_secs(2)))?;
        let mut ipc = Self(Box::new(connection));
        ipc.send(0, &serde_json::json!({"v": 1, "client_id": client_id}))?;
        let (opcode, _) = ipc.receive()?;
        if opcode != 1 {
            return Err(std::io::Error::other("Discord IPC handshake failed"));
        }
        Ok(ipc)
    }

    fn send(&mut self, opcode: u32, payload: &serde_json::Value) -> std::io::Result<()> {
        let bytes = serde_json::to_vec(payload)
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        self.0.write_all(&opcode.to_le_bytes())?;
        self.0.write_all(&(bytes.len() as u32).to_le_bytes())?;
        self.0.write_all(&bytes)?;
        self.0.flush()
    }

    fn receive(&mut self) -> std::io::Result<(u32, serde_json::Value)> {
        let mut header = [0; 8];
        self.0.read_exact(&mut header)?;
        let opcode = u32::from_le_bytes(header[..4].try_into().unwrap());
        let length = u32::from_le_bytes(header[4..].try_into().unwrap()) as usize;
        if length > 1024 * 1024 {
            return Err(std::io::Error::other("Discord IPC frame too large"));
        }
        let mut bytes = vec![0; length];
        self.0.read_exact(&mut bytes)?;
        let value = serde_json::from_slice(&bytes)
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        Ok((opcode, value))
    }
}

#[cfg(target_os = "linux")]
fn linux_paths() -> Vec<PathBuf> {
    let mut seen = std::collections::HashSet::new();
    let mut dirs = Vec::new();
    for key in ["XDG_RUNTIME_DIR", "TMPDIR", "TMP", "TEMP"] {
        if let Some(dir) = std::env::var_os(key).filter(|dir| !dir.is_empty()) {
            let dir = PathBuf::from(dir);
            if seen.insert(dir.clone()) {
                dirs.push(dir);
            }
        }
    }
    let tmp = PathBuf::from("/tmp");
    if seen.insert(tmp.clone()) {
        dirs.push(tmp);
    }
    dirs.into_iter()
        .flat_map(|dir| (0..10).map(move |index| dir.join(format!("discord-ipc-{index}"))))
        .collect()
}

#[derive(Clone)]
pub(crate) struct Presence {
    game_running: Arc<Mutex<bool>>,
    updates: mpsc::Sender<bool>,
}

impl Presence {
    pub(crate) fn start() -> Self {
        const CLIENT_ID: &str = "1583215050209104036";
        let game_running = Arc::new(Mutex::new(false));
        let (updates, receive) = mpsc::channel();
        let mode = Arc::clone(&game_running);
        let _ = thread::Builder::new()
            .name("discord-presence".into())
            .spawn(move || run(CLIENT_ID.to_owned(), mode, receive));
        Self {
            game_running,
            updates,
        }
    }

    pub(crate) fn set_game_running(&self, running: bool) {
        *self.game_running.lock().unwrap() = running;
        let _ = self.updates.send(running);
    }
}

fn run(client_id: String, game_running: Arc<Mutex<bool>>, receive: mpsc::Receiver<bool>) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NONCE: AtomicU64 = AtomicU64::new(0);
    let hardware = crate::hardware::detect();
    let gpu_image = match hardware.vendor_id {
        Some(0x10de) => Some("nvidia"),
        Some(0x1002) => Some("amd"),
        Some(0x8086) => Some("intel"),
        _ => None,
    };
    let os = host_os_label(&hardware.os);
    let version = format!("v{}", crate::updater::CURRENT_VERSION);
    let mut ipc: Option<Ipc> = None;
    loop {
        if ipc.is_none() {
            ipc = Ipc::connect(&client_id).ok();
        }
        if let Some(connection) = ipc.as_mut() {
            let playing = *game_running.lock().unwrap();
            let large_image = if playing { "vi" } else { "logo_v2" };
            let details = if playing { "In game" } else { "In launcher" };
            let mut assets = serde_json::json!({"large_image": large_image});
            if let Some(image) = gpu_image {
                assets["small_image"] = image.into();
                assets["small_text"] = hardware.gpu.as_deref().unwrap_or("GPU").into();
            }
            let payload = serde_json::json!({
                "cmd": "SET_ACTIVITY",
                "args": {
                    "pid": std::process::id(),
                    "activity": {
                        "type": 0,
                        "details": details,
                        "state": format!("{version} · {os}"),
                        "assets": assets
                    }
                },
                "nonce": format!("{}-{}", std::process::id(), NONCE.fetch_add(1, Ordering::Relaxed))
            });
            if connection.send(1, &payload).is_err() || connection.receive().is_err() {
                ipc = None;
            }
        }
        match receive.recv_timeout(Duration::from_secs(30)) {
            Ok(_) | Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    if let Some(connection) = ipc.as_mut() {
        let _ = connection.send(
            1,
            &serde_json::json!({
                "cmd": "SET_ACTIVITY",
                "args": {"pid": std::process::id(), "activity": null},
                "nonce": format!("{}-{}", std::process::id(), NONCE.fetch_add(1, Ordering::Relaxed))
            }),
        );
    }
}

fn host_os_label(os: &str) -> String {
    if os.starts_with("Windows 11") {
        return "Windows 11".into();
    }
    if os.starts_with("Windows") {
        return "Windows 10".into();
    }

    let distro = os.split('(').next().unwrap_or(os).trim();
    let words: Vec<_> = distro.split_whitespace().collect();
    let without_version = words
        .iter()
        .position(|word| word.chars().any(|ch| ch.is_ascii_digit()))
        .map(|end| words[..end].join(" "))
        .unwrap_or_else(|| distro.to_owned());
    without_version
        .strip_suffix(" Linux")
        .unwrap_or(&without_version)
        .trim()
        .to_owned()
}
