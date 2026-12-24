// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The ANSI escape codes in `nisshi`'s text log lines: present only when the stream that carries
//! the log is a terminal and `NO_COLOR` is unset or empty.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::run_with_env;

const ESC: u8 = 0x1b;

/// A broker on a storage engine that nothing accepts, so it exits during startup. It logs to
/// stdout.
const BROKER: [&str; 4] = [
    "broker",
    "--storage-engine",
    "no-such-engine://nisshi/",
    "--silent",
];

/// A missing port makes the client exit after it logs to stderr and before it tries DNS
/// or opens a connection.
const CLIENT_TOOL: [&str; 4] = ["topic", "list", "--broker", "tcp://127.0.0.1"];

/// Both commands log at debug before they exit. The final error alone is not a log event.
const DEBUG_LOG: (&str, &str) = ("RUST_LOG", "debug");

fn has_escape_codes(bytes: &[u8]) -> bool {
    bytes.contains(&ESC)
}

#[test]
fn broker_logs_on_a_pipe_carry_no_escape_codes() {
    let output = run_with_env(&BROKER, &[DEBUG_LOG]);
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(stdout.contains("DEBUG"), "{output:?}");
    assert!(!has_escape_codes(&output.stdout), "{stdout:?}");
}

#[test]
fn client_tool_logs_on_a_pipe_carry_no_escape_codes() {
    let output = run_with_env(&CLIENT_TOOL, &[DEBUG_LOG]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(stderr.contains("DEBUG"), "{output:?}");
    assert!(!has_escape_codes(&output.stderr), "{stderr:?}");
}

#[cfg(unix)]
mod on_a_terminal {
    use super::{BROKER, CLIENT_TOOL, DEBUG_LOG, has_escape_codes};
    use crate::common::{command_with_env, finish};
    use nix::{
        errno::Errno,
        fcntl::{FcntlArg, FdFlag, fcntl},
        pty::openpty,
    };
    use std::{
        fs::File,
        io::{ErrorKind, Read},
        process::Output,
        thread,
    };

    /// The stream of `nisshi` that a pseudoterminal takes.
    enum Stream {
        Stdout,
        Stderr,
    }

    /// Runs `nisshi` with `stream` on a new pseudoterminal, the other output on a pipe and
    /// stdin connected to the null device. Returns the terminal text separately, so `stream`
    /// is empty in the returned [`Output`].
    fn run_on_a_terminal(args: &[&str], env: &[(&str, &str)], stream: Stream) -> (Output, String) {
        let pty = openpty(None, None).expect("pseudoterminal opens");
        // `openpty` leaves both ends open across `exec`. Another test's child would then hold a
        // copy of this slave end, and the master here would read no end until that child exits
        // too. The child that gets the slave end as its stream still has it: the copy onto its
        // stdout or stderr does not keep the flag.
        for end in [&pty.master, &pty.slave] {
            _ = fcntl(end, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC)).expect("close-on-exec set");
        }

        let mut command = command_with_env(args, env);
        _ = match stream {
            Stream::Stdout => command.stdout(pty.slave),
            Stream::Stderr => command.stderr(pty.slave),
        };

        let process = command.spawn().expect("command starts");
        // `command` holds this process's copy of the slave end. A read of the master end returns
        // end of file (EIO on Linux) only once every copy of the slave end is closed, so
        // `read_terminal` would never return while `command` lives.
        drop(command);

        let reader = thread::spawn(move || read_terminal(File::from(pty.master)));
        let output = finish(process);
        let terminal = reader.join().expect("terminal reader");

        (output, terminal)
    }

    /// Reads the master end of a pseudoterminal until its slave end is closed.
    fn read_terminal(mut master: File) -> String {
        let mut bytes = Vec::new();
        let mut buffer = [0; 4096];

        loop {
            match master.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => bytes.extend_from_slice(&buffer[..read]),
                Err(err) if err.kind() == ErrorKind::Interrupted => {}
                // Linux reports EIO, not an end of file, once the slave end is closed.
                Err(err) if err.raw_os_error() == Some(Errno::EIO as i32) => break,
                Err(err) => panic!("reading the terminal: {err}"),
            }
        }

        String::from_utf8_lossy(&bytes).into_owned()
    }

    #[test]
    fn piped_broker_logs_carry_no_escape_codes_when_stderr_is_a_terminal() {
        let (output, _) = run_on_a_terminal(&BROKER, &[DEBUG_LOG], Stream::Stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);

        assert!(stdout.contains("DEBUG"), "{output:?}");
        assert!(!has_escape_codes(&output.stdout), "{stdout:?}");
    }

    #[test]
    fn piped_client_tool_logs_carry_no_escape_codes_when_stdout_is_a_terminal() {
        let (output, _) = run_on_a_terminal(&CLIENT_TOOL, &[DEBUG_LOG], Stream::Stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(stderr.contains("DEBUG"), "{output:?}");
        assert!(!has_escape_codes(&output.stderr), "{stderr:?}");
    }

    #[test]
    fn broker_logs_on_a_terminal_carry_escape_codes() {
        let (output, terminal) = run_on_a_terminal(&BROKER, &[DEBUG_LOG], Stream::Stdout);

        assert!(terminal.contains("DEBUG"), "{terminal:?} {output:?}");
        assert!(has_escape_codes(terminal.as_bytes()), "{terminal:?}");
    }

    #[test]
    fn client_tool_logs_on_a_terminal_carry_escape_codes() {
        let (output, terminal) = run_on_a_terminal(&CLIENT_TOOL, &[DEBUG_LOG], Stream::Stderr);

        assert!(terminal.contains("DEBUG"), "{terminal:?} {output:?}");
        assert!(has_escape_codes(terminal.as_bytes()), "{terminal:?}");
    }

    #[test]
    fn an_empty_no_color_keeps_escape_codes_on_a_terminal() {
        let (output, terminal) =
            run_on_a_terminal(&BROKER, &[DEBUG_LOG, ("NO_COLOR", "")], Stream::Stdout);

        assert!(terminal.contains("DEBUG"), "{terminal:?} {output:?}");
        assert!(has_escape_codes(terminal.as_bytes()), "{terminal:?}");
    }

    #[test]
    fn no_color_keeps_escape_codes_off_a_terminal() {
        let (output, terminal) =
            run_on_a_terminal(&BROKER, &[DEBUG_LOG, ("NO_COLOR", "1")], Stream::Stdout);

        assert!(terminal.contains("DEBUG"), "{terminal:?} {output:?}");
        assert!(!has_escape_codes(terminal.as_bytes()), "{terminal:?}");
    }
}
