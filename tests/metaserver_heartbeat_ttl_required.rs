// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The metaserver's heartbeat TTL has no off switch: `0` and other out-of-range values are
//! refused before serving, and the default is 15000 ms across a kill and restart.
#![cfg(all(unix, feature = "meta-server"))]
mod node_regime;
use node_regime::processes;
use std::{
    io::Read,
    process::{Command, Stdio},
    time::Duration,
};

const SETTING: &str = "MATRIXOBJECT_METASERVER_HEARTBEAT_TTL_MS";

#[test]
fn a_heartbeat_ttl_of_zero_or_out_of_range_is_refused_before_serving() {
    for value in ["0", "999", "3600001"] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_metaserver"))
            .env("MATRIXOBJECT_METASERVER_ADDR", "127.0.0.1:0")
            .env(SETTING, value)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let status = processes::reap_within(&mut child, Duration::from_secs(10));
        if status.is_none() {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("a heartbeat TTL of {value} started a metaserver");
        }
        assert_eq!(status, Some(2), "{value}");
        let mut error = String::new();
        child.stderr.take().unwrap().read_to_string(&mut error).unwrap();
        assert!(
            error.contains(SETTING) && error.contains("1000..3600000"),
            "{value}: {error}"
        );
    }
}

#[test]
fn the_default_heartbeat_ttl_is_fifteen_seconds_and_survives_a_restart() {
    let dir = std::env::temp_dir().join(node_regime::run_token("metaserver-ttl-default"));
    std::fs::create_dir_all(&dir).unwrap();
    let start = || {
        let mut child = Command::new(env!("CARGO_BIN_EXE_metaserver"))
            .env("MATRIXOBJECT_METASERVER_ADDR", "127.0.0.1:0")
            .env("MATRIXOBJECT_METASERVER_STATE_DIR", &dir)
            .env_remove(SETTING)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut line = String::new();
        let mut out = std::io::BufReader::new(child.stdout.take().unwrap());
        std::io::BufRead::read_line(&mut out, &mut line).unwrap();
        (child, line)
    };
    for _ in 0..2 {
        let (mut child, line) = start();
        assert!(line.contains("heartbeat_ttl_ms=15000"), "{line}");
        child.kill().unwrap();
        assert!(processes::reap_within(&mut child, Duration::from_secs(5)).is_some());
    }
    let _ = std::fs::remove_dir_all(&dir);
}
