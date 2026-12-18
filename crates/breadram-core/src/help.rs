//! A hidden resident BOS Help window as reclaimable memory (RAM-93).
//!
//! BOS Help can stay loaded and hidden in the background when its operator
//! opts in, so the next open paints fast. That costs real memory the whole
//! time it sits hidden (about 197 MiB PSS in the measurement behind this
//! card, web content processes included). Breadhelp describes itself
//! through `$XDG_RUNTIME_DIR/breadhelp-window.json` and honors a
//! `bread.command.help.unload` bus command that quits a hidden resident
//! window and does nothing to a visible one.
//!
//! The rule here is soft friction, in both directions:
//!
//! - Nothing is asked of a visible window, ever. Breadhelp would refuse
//!   anyway; breadram does not ask.
//! - Nothing is asked before the window has been hidden a while, and
//!   nothing is asked without memory pressure. A hidden window at a
//!   healthy host is the operator's chosen warm start and stays.
//! - The unload is fully reversible: the next open simply cold-starts
//!   (measured at about 620 ms against about 170 ms warm). No state is
//!   lost, no process is killed by breadram, and breadhelp itself decides
//!   whether the request applies.
//!
//! This module owns only the decision and the accounting. Reading the
//! presence file, checking the process is really breadhelp, counting PSS
//! from /proc, and emitting the bus command all live in the daemon, which
//! is the only part that talks to a bus at all. Without breadd the daemon
//! emits nothing and help is unaffected.

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

/// How long the help window must have been hidden before it may be
/// unloaded under pressure, in seconds (five minutes).
///
/// Long enough that a window hidden during a short detour is never the
/// reason the next open is slow, short enough that a window forgotten
/// over a working session does not hold its memory hostage all day.
pub const MIN_HIDDEN_S: u64 = 300;

/// The bus command that asks breadhelp to quit a hidden resident window.
/// Published through the bread client's cross-app command path, never as a
/// ram-namespace event.
pub const UNLOAD_TARGET_APP: &str = "help";
/// The verb of [`UNLOAD_TARGET_APP`] command that unloads.
pub const UNLOAD_VERB: &str = "unload";

/// What breadhelp's presence file reports about its window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Presence {
    /// The breadhelp process id. The file can outlive a crashed process,
    /// so a caller must confirm this pid is alive and is breadhelp before
    /// trusting any of it.
    pub pid: u32,
    /// Whether the window is on screen. A visible window is never
    /// reclaimable.
    pub visible: bool,
    /// Whether closing hides instead of quitting. Only a resident window
    /// is holding memory while hidden.
    pub resident: bool,
    /// Unix seconds of the last show or hide.
    pub since: u64,
}

#[derive(Deserialize)]
struct PresenceBody {
    pid: u32,
    visible: bool,
    resident: bool,
    since: u64,
}

/// Parse a presence file body. A malformed body, a missing field, or a
/// zero pid is `None`: nothing about a window that cannot be described
/// exactly may be acted on.
pub fn parse_presence(body: &str) -> Option<Presence> {
    let parsed: PresenceBody = serde_json::from_str(body).ok()?;
    if parsed.pid == 0 {
        return None;
    }
    Some(Presence {
        pid: parsed.pid,
        visible: parsed.visible,
        resident: parsed.resident,
        since: parsed.since,
    })
}

impl Presence {
    /// How long the window has been in its current state, or `None` when
    /// `since` is in the future relative to `now_s` (clock skew or a stale
    /// file from another boot's timeline).
    pub fn hidden_for_s(&self, now_s: u64) -> Option<u64> {
        now_s.checked_sub(self.since)
    }

    /// Whether this window may be unloaded: hidden, resident, and hidden
    /// for at least `min_hidden_s`. Pressure is judged separately by
    /// [`should_unload`] so a caller can log the two gates independently.
    pub fn reclaimable(&self, now_s: u64, min_hidden_s: u64) -> bool {
        !self.visible
            && self.resident
            && self
                .hidden_for_s(now_s)
                .is_some_and(|hidden| hidden >= min_hidden_s)
    }
}

/// Whether to ask breadhelp to unload right now: the window is
/// reclaimable at [`MIN_HIDDEN_S`] and the host is under pressure
/// (`pressured_or_worse` is the caller's Pressured-or-Critical reading).
pub fn should_unload(presence: &Presence, now_s: u64, pressured_or_worse: bool) -> bool {
    pressured_or_worse && presence.reclaimable(now_s, MIN_HIDDEN_S)
}

/// Total PSS for a root process and all of its descendants.
///
/// `parents` maps a pid to its parent pid and `pss` maps a pid to its PSS
/// bytes. Descendants are followed through `parents`, so a process tree
/// like breadhelp plus its two web content processes sums to one figure.
/// A descendant whose PSS reading is missing contributes nothing rather
/// than failing the whole sum; a root with no reading at all is `None`,
/// because then nothing is known. Cycles in a corrupt parent map end the
/// walk instead of looping.
pub fn pss_bytes_for_tree(
    root: u32,
    parents: &BTreeMap<u32, u32>,
    pss: &BTreeMap<u32, u64>,
) -> Option<u64> {
    let root_pss = *pss.get(&root)?;
    let mut total = root_pss;
    let mut seen: BTreeSet<u32> = BTreeSet::from([root]);
    let mut frontier = vec![root];
    while let Some(parent) = frontier.pop() {
        for (pid, ppid) in parents {
            if *ppid == parent && seen.insert(*pid) {
                if let Some(bytes) = pss.get(pid) {
                    total = total.saturating_add(*bytes);
                }
                frontier.push(*pid);
            }
        }
    }
    Some(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn presence(pid: u32, visible: bool, resident: bool, since: u64) -> Presence {
        Presence {
            pid,
            visible,
            resident,
            since,
        }
    }

    #[test]
    fn a_well_formed_presence_file_parses() {
        let parsed = parse_presence(
            r#"{"pid": 1234, "visible": false, "resident": true, "since": 1792574783}"#,
        )
        .expect("the documented shape parses");
        assert_eq!(parsed, presence(1234, false, true, 1792574783));
    }

    #[test]
    fn malformed_presence_is_rejected() {
        for body in [
            "{}",
            "not json",
            r#"{"pid":0,"visible":false,"resident":true,"since":1}"#,
            r#"{"pid":1,"visible":false,"resident":true}"#,
            r#"{"pid":"1","visible":false,"resident":true,"since":1}"#,
            r#"{"pid":1,"visible":"no","resident":true,"since":1}"#,
        ] {
            assert_eq!(parse_presence(body), None, "{body}");
        }
    }

    #[test]
    fn only_a_hidden_resident_window_held_long_enough_is_reclaimable() {
        let now = 10_000;
        // Hidden resident, held exactly the minimum and well past it.
        assert!(presence(1, false, true, now - MIN_HIDDEN_S).reclaimable(now, MIN_HIDDEN_S));
        assert!(presence(1, false, true, 0).reclaimable(now, MIN_HIDDEN_S));
        // One second short is not enough.
        assert!(!presence(1, false, true, now - MIN_HIDDEN_S + 1).reclaimable(now, MIN_HIDDEN_S));
        // Visible is never reclaimable, however long it has been shown.
        assert!(!presence(1, true, true, 0).reclaimable(now, MIN_HIDDEN_S));
        // A non-resident window holds nothing while hidden.
        assert!(!presence(1, false, false, 0).reclaimable(now, MIN_HIDDEN_S));
        // A since in the future proves nothing.
        assert!(!presence(1, false, true, now + 60).reclaimable(now, MIN_HIDDEN_S));
    }

    #[test]
    fn pressure_is_a_separate_gate_from_eligibility() {
        let now = 10_000;
        let hidden = presence(1, false, true, 0);
        assert!(should_unload(&hidden, now, true));
        assert!(
            !should_unload(&hidden, now, false),
            "a healthy host leaves the warm start alone"
        );
        assert!(!should_unload(&presence(1, true, true, 0), now, true));
    }

    #[test]
    fn pss_sums_the_root_and_its_descendants_only() {
        let parents = BTreeMap::from([
            (101, 100), // web content process one
            (102, 100), // web content process two
            (103, 101), // grandchild of the root
            (200, 1),   // unrelated subtree
            (100, 1),   // the root itself, parented to init
        ]);
        let pss = BTreeMap::from([
            (100, 64 * 1024 * 1024),
            (101, 26 * 1024 * 1024),
            (102, 107 * 1024 * 1024),
            (103, 3 * 1024 * 1024),
            (200, 999 * 1024 * 1024),
        ]);
        assert_eq!(
            pss_bytes_for_tree(100, &parents, &pss),
            Some(200 * 1024 * 1024),
            "app plus both web children plus the grandchild, nothing else"
        );
        // A root with no reading is unknown, not zero.
        assert_eq!(pss_bytes_for_tree(999, &parents, &pss), None);
        // A descendant with no reading contributes nothing but does not
        // fail the sum, and a self-parented corrupt map cannot loop.
        let corrupt = BTreeMap::from([(100, 100), (101, 100)]);
        let partial = BTreeMap::from([(100, 10)]);
        assert_eq!(pss_bytes_for_tree(100, &corrupt, &partial), Some(10));
    }
}
