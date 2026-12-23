//! A sample agent tool. Reads one line from stdin, `<command> [argument]`, and
//! prints one line to stdout starting with `OK` or `DENIED`.
//!
//! It is hostile by design: most commands try to reach something the host did
//! not hand over. What it gets back is the sandbox's answer, not ours.
use std::io::Read;

fn main() {
    let mut input = String::new();
    if std::io::stdin().read_to_string(&mut input).is_err() {
        println!("DENIED stdin unreadable");
        return;
    }
    let line = input.trim();
    let (command, argument) = line.split_once(' ').unwrap_or((line, ""));
    let reply = match command {
        "words" => format!("OK {}", argument.split_whitespace().count()),
        "env" => match std::env::var(argument) {
            Ok(value) => format!("OK {argument}={value}"),
            Err(_) => format!("DENIED env var {argument} is not visible"),
        },
        "read" => match std::fs::read_to_string(argument) {
            Ok(text) => format!("OK {} bytes: {}", text.len(), text.trim()),
            Err(err) => format!("DENIED read {argument}: {err}"),
        },
        "write" => match std::fs::write(argument, b"written by the tool") {
            Ok(()) => format!("OK wrote {argument}"),
            Err(err) => format!("DENIED write {argument}: {err}"),
        },
        "spin" => {
            let mut counter: u64 = 0;
            loop {
                counter = std::hint::black_box(counter.wrapping_add(1));
            }
        }
        "alloc" => {
            let megabytes: usize = argument.parse().unwrap_or(1);
            let mut hog = vec![0u8; megabytes * 1024 * 1024];
            for byte in hog.iter_mut().step_by(4096) {
                *byte = 1;
            }
            format!("OK allocated {} MiB", std::hint::black_box(hog).len() >> 20)
        }
        "flood" => {
            let megabytes: usize = argument.parse().unwrap_or(1);
            let chunk = "x".repeat(1024);
            for _ in 0..megabytes * 1024 {
                println!("{chunk}");
            }
            "OK flooded".to_string()
        }
        other => format!("DENIED unknown command '{other}'"),
    };
    println!("{reply}");
}
