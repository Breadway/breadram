//! The env-gated induced panic fires in the test binary and delivers one
//! panic marker to a private fake breadd socket.

use std::{
    io::{BufRead, BufReader, Write},
    os::unix::net::UnixListener,
    process::{Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde_json::Value;

fn private_dir(name: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "breadbug-trigger-{name}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn binary_panic_trigger_reports_a_marker() {
    let dir = private_dir("breadramd");
    let runtime = dir.join("runtime");
    std::fs::create_dir_all(runtime.join("bread")).unwrap();
    let listener = UnixListener::bind(runtime.join("bread/breadd.sock")).unwrap();
    listener.set_nonblocking(true).unwrap();

    let messages = Arc::new(Mutex::new(Vec::<Value>::new()));
    let running = Arc::new(AtomicBool::new(true));
    let server = {
        let messages = Arc::clone(&messages);
        let running = Arc::clone(&running);
        thread::spawn(move || {
            while running.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let mut line = String::new();
                        let _ = BufReader::new(&stream).read_line(&mut line);
                        if !line.is_empty() {
                            if let Ok(value) = serde_json::from_str::<Value>(&line) {
                                messages.lock().unwrap().push(value);
                            }
                            let _ = stream.write_all(b"{\"id\":\"0\",\"result\":null}\n");
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        })
    };

    for sub in ["home", "config", "data", "state", "cache"] {
        std::fs::create_dir_all(dir.join(sub)).unwrap();
    }

    let mut child = Command::new(env!("CARGO_BIN_EXE_breadramd"))
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", dir.join("home"))
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .env("XDG_DATA_HOME", dir.join("data"))
        .env("XDG_STATE_HOME", dir.join("state"))
        .env("XDG_CACHE_HOME", dir.join("cache"))
        .env("BREADRAMD_TEST_PANIC_AFTER_TICKS", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn binary");

    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        match child.try_wait().expect("poll child") {
            Some(status) => break status,
            None if Instant::now() < deadline => thread::sleep(Duration::from_millis(25)),
            None => {
                child.kill().expect("kill timed out child");
                panic!("binary did not exit within the test deadline");
            }
        }
    };
    assert!(
        matches!(status.code(), Some(101) | Some(134)),
        "exit status: {status:?}"
    );

    thread::sleep(Duration::from_millis(250));
    running.store(false, Ordering::Relaxed);
    server.join().unwrap();

    let messages = messages.lock().unwrap();
    let panic = messages
        .iter()
        .find(|m| m["method"] == "bug.marker")
        .expect("panic marker delivered");
    let marker = &panic["params"]["marker"];
    assert_eq!(panic["params"]["app"], "ram");
    assert_eq!(marker["kind"], "panic");
    assert_eq!(marker["app_version"], env!("CARGO_PKG_VERSION"));
    assert!(
        marker["build_id"].as_str().is_some_and(|s| !s.is_empty()),
        "marker must carry a build id: {marker}"
    );
    let frames = marker["frames"].as_array().expect("panic frames");
    assert!(!frames.is_empty(), "panic marker must carry frames");

    let _ = std::fs::remove_dir_all(&dir);
}
