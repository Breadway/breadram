//! The optional Knead integration.
//!
//! Knead knows which windows there are, which can be seen, and which is being
//! used. It is asked once and then says so itself whenever that changes, so
//! nothing is polled while the desktop is still. Without Knead there is no
//! view, and every workload keeps its standalone priority.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use breadram_core::inventory::Workload;
use breadram_core::policy::DesktopRole;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

/// How long to wait before looking for a Knead again.
const RETRY: Duration = Duration::from_secs(5);
/// Longer than any description of a desktop.
const MAX_LINE: u64 = 4 * 1024 * 1024;

/// What Knead last said, by process.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Desktop {
    roles: HashMap<u32, DesktopRole>,
}

impl Desktop {
    /// The most important role of any process in the workload.
    pub fn role(&self, workload: &Workload) -> DesktopRole {
        let roles = workload.pids.iter().filter_map(|pid| self.roles.get(pid));
        roles.max().copied().unwrap_or_default()
    }

    /// Read what Knead calls its state. `knead` is Knead's own process.
    fn read(state: &Value, knead: Option<u32>) -> Self {
        let mut roles: HashMap<u32, DesktopRole> = HashMap::new();
        let pid_of = |id: &Value| {
            let id = id.as_u64()?.to_string();
            u32::try_from(state["windows"][id]["pid"].as_u64()?).ok()
        };
        let list = |value: &Value| value.as_array().cloned().unwrap_or_default();
        let mut note = |pid: Option<u32>, role: DesktopRole| {
            if let Some(pid) = pid {
                let now = roles.entry(pid).or_default();
                *now = role.max(*now);
            }
        };
        // Every window is somewhere, but one that is only named here is not seen.
        for window in state["windows"].as_object().into_iter().flatten() {
            let pid = window.1["pid"].as_u64().and_then(|p| u32::try_from(p).ok());
            note(pid, DesktopRole::Hidden);
        }
        for screen in list(&state["screens"]) {
            for workspace in list(&screen["workspaces"]) {
                for window in list(&workspace["windows"]) {
                    if workspace["active"] != true || window["hidden"] == true {
                        continue;
                    }
                    let used = window["focused"] == true && screen["active"] == true;
                    let role = if used {
                        DesktopRole::InUse
                    } else {
                        DesktopRole::Visible
                    };
                    note(pid_of(&window["id"]), role);
                }
            }
        }
        for small in list(&state["pips"]) {
            note(pid_of(&small), DesktopRole::Visible);
        }
        note(knead, DesktopRole::Desktop);
        Self { roles }
    }
}

/// Shared by the listener and the monitor.
pub type View = Arc<RwLock<Desktop>>;

/// The view as it is now.
pub fn now(view: &View) -> Desktop {
    view.read()
        .map(|desktop| desktop.clone())
        .unwrap_or_default()
}

fn store(view: &View, desktop: Desktop) {
    if let Ok(mut now) = view.write() {
        *now = desktop;
    }
}

/// Every Knead of this user that might be running.
fn sockets(dir: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
    let mut found: Vec<PathBuf> = entries
        .map(|entry| entry.path())
        .filter(|path| {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            name.starts_with("knead-") && name.ends_with(".sock")
        })
        .collect();
    found.sort();
    found
}

/// Listen to one Knead until it leaves.
async fn follow(path: &Path, view: &View) -> std::io::Result<()> {
    let mut stream = UnixStream::connect(path).await?;
    let knead = stream.peer_cred()?.pid();
    let knead = knead.and_then(|pid| u32::try_from(pid).ok());
    stream.write_all(b"{\"request\":\"subscribe\"}\n").await?;
    let mut reader = BufReader::new(stream);
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = (&mut reader)
            .take(MAX_LINE)
            .read_until(b'\n', &mut line)
            .await?;
        if read == 0 || line.last() != Some(&b'\n') {
            return Ok(());
        }
        let Ok(said) = serde_json::from_slice::<Value>(&line) else {
            continue;
        };
        // The answer to the question has no name. Later ones are events.
        if said["ok"] == false {
            return Ok(());
        }
        if said["ok"] == true || said["event"] == "state" {
            store(view, Desktop::read(&said["data"], knead));
        }
    }
}

/// Follow whichever Knead is running, for as long as the daemon does.
pub fn listen(dir: PathBuf) -> View {
    let view = View::default();
    let shared = Arc::clone(&view);
    tokio::spawn(async move {
        loop {
            for path in sockets(&dir) {
                let _ = follow(&path, &shared).await;
                // Old news about windows that are gone would mislead.
                store(&shared, Desktop::default());
            }
            tokio::time::sleep(RETRY).await;
        }
    });
    view
}

#[cfg(test)]
mod tests {
    use super::*;
    use breadram_core::inventory::{ControlLevel, MemoryAccounting, WorkloadId};
    use serde_json::json;
    use tokio::net::UnixListener;

    fn state() -> Value {
        json!({
            "windows": {
                "1": { "app": "game", "pid": 10 },
                "2": { "app": "chat", "pid": 20 },
                "3": { "app": "mail", "pid": 30 },
                "4": { "app": "video", "pid": 40 },
                "5": { "app": "stacked", "pid": 50 },
                "6": { "app": "unknown", "pid": null },
            },
            "screens": [
                { "active": true, "workspaces": [
                    { "active": true, "windows": [
                        { "id": 1, "focused": true, "hidden": false },
                        { "id": 5, "focused": false, "hidden": true },
                    ] },
                    { "active": false, "windows": [{ "id": 3, "focused": false, "hidden": false }] },
                ] },
                { "active": false, "workspaces": [
                    { "active": true, "windows": [{ "id": 2, "focused": true, "hidden": false }] },
                ] },
            ],
            "pips": [4],
        })
    }

    fn workload(pids: &[u32]) -> Workload {
        Workload {
            id: WorkloadId {
                scope: "unit:a.scope".into(),
                generation: 1,
            },
            name: "a".into(),
            pids: pids.to_vec(),
            accounting: MemoryAccounting::Cgroup {
                current_bytes: None,
            },
            control: ControlLevel::Eligible,
            limit_bytes: None,
            ancestor_bytes: None,
            programs: Vec::new(),
        }
    }

    #[test]
    fn windows_become_roles() {
        let desktop = Desktop::read(&state(), Some(99));
        let role = |pids: &[u32]| desktop.role(&workload(pids));
        assert_eq!(role(&[10]), DesktopRole::InUse);
        // Focused on a screen that is not the one in use.
        assert_eq!(role(&[20]), DesktopRole::Visible);
        assert_eq!(role(&[30]), DesktopRole::Hidden);
        assert_eq!(role(&[40]), DesktopRole::Visible);
        assert_eq!(role(&[50]), DesktopRole::Hidden);
        assert_eq!(role(&[7]), DesktopRole::Unknown);
        // Sharing a session with the desktop outweighs everything.
        assert_eq!(role(&[30, 99, 10]), DesktopRole::Desktop);
    }

    #[tokio::test]
    async fn a_knead_is_followed_and_forgotten() {
        let dir = std::env::temp_dir().join(format!("breadram-knead-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("knead-wayland-1.sock");
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let view = View::default();
        let shared = Arc::clone(&view);
        let following = tokio::spawn(async move { follow(&path, &shared).await });

        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut asked = String::new();
        stream.read_line(&mut asked).await.unwrap();
        assert_eq!(asked.trim(), r#"{"request":"subscribe"}"#);
        let first = json!({ "ok": true, "data": state() });
        let next = json!({ "event": "state", "data": { "windows": { "1": { "pid": 10 } } } });
        let other = json!({ "event": "hints", "data": { "show": true } });
        stream
            .write_all(format!("{first}\n").as_bytes())
            .await
            .unwrap();
        while now(&view).role(&workload(&[10])) != DesktopRole::InUse {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        stream
            .write_all(format!("{next}\nnonsense\n{other}\n").as_bytes())
            .await
            .unwrap();
        while now(&view).role(&workload(&[10])) != DesktopRole::Hidden {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // This test is on both ends, so it is the desktop.
        let us = std::process::id();
        assert_eq!(now(&view).role(&workload(&[us])), DesktopRole::Desktop);
        drop(stream);
        following.await.unwrap().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
}
