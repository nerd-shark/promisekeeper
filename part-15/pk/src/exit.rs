//! Exit codes a script can branch on, and the one error type that maps to one.

use std::process::ExitCode;

use crate::run::Fate;

/// What `pk` tells the shell. Clap itself exits with 2 on a usage error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// Every promise resolved.
    Ok = 0,
    /// Anything unexpected: I/O failure, a panicked task.
    Internal = 1,
    /// The task file could not be read, parsed or validated.
    InvalidInput = 3,
    /// At least one promise failed or timed out.
    PromisesFailed = 4,
    /// Nothing failed, but at least one promise was cancelled.
    Cancelled = 5,
}

impl From<Exit> for ExitCode {
    fn from(exit: Exit) -> Self {
        ExitCode::from(exit as u8)
    }
}

/// An error the user caused and can fix. `main` maps it to [`Exit::InvalidInput`].
#[derive(Debug, thiserror::Error)]
pub enum InputError {
    #[error("cannot read {path}")]
    Read {
        path: String,
        source: std::io::Error,
    },
    #[error("{path} is not a valid task file")]
    Parse {
        path: String,
        source: serde_json::Error,
    },
    #[error("{} invalid task(s):\n  {}", .0.len(), .0.join("\n  "))]
    Invalid(Vec<String>),
    #[error("{0} contains no tasks")]
    Empty(String),
    #[error("--cancel task number {number} is out of range (the file has {count} tasks)")]
    CancelOutOfRange { number: usize, count: usize },
}

/// Failures outrank cancellations: a script that sees 5 knows nothing broke.
pub fn exit_for(fates: &[Fate]) -> Exit {
    if fates
        .iter()
        .any(|f| matches!(f, Fate::Failed(_) | Fate::TimedOut))
    {
        Exit::PromisesFailed
    } else if fates.iter().any(|f| matches!(f, Fate::Cancelled)) {
        Exit::Cancelled
    } else {
        Exit::Ok
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok() -> Fate {
        Fate::Resolved("done".into())
    }

    #[test]
    fn all_resolved_is_zero() {
        assert_eq!(exit_for(&[ok(), ok()]), Exit::Ok);
        assert_eq!(exit_for(&[]), Exit::Ok);
    }

    #[test]
    fn failure_or_timeout_is_four_even_with_a_cancel() {
        assert_eq!(exit_for(&[ok(), Fate::TimedOut]), Exit::PromisesFailed);
        assert_eq!(
            exit_for(&[Fate::Cancelled, Fate::Failed("x".into())]),
            Exit::PromisesFailed
        );
    }

    #[test]
    fn cancel_alone_is_five() {
        assert_eq!(exit_for(&[ok(), Fate::Cancelled]), Exit::Cancelled);
    }

    #[test]
    fn codes_are_stable() {
        assert_eq!(Exit::Ok as u8, 0);
        assert_eq!(Exit::InvalidInput as u8, 3);
        assert_eq!(Exit::PromisesFailed as u8, 4);
        assert_eq!(Exit::Cancelled as u8, 5);
    }
}
