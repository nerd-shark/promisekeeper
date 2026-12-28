//! How a run is shown to a human: plain lines, a live dashboard, or nothing.

use std::collections::HashMap;
use std::time::Duration;

use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use promisekeeper::{PromiseId, StatusUpdate};

use crate::run::{fate_of, Fate, Outcome};

/// Receives every status update from the engine's `mpsc` channel.
pub trait Reporter: Send {
    /// Called once, before any update, with every promise id and task text.
    fn begin(&mut self, promises: &[(PromiseId, String)]);
    /// `number` is the 1-based position of the task in the file.
    fn update(&mut self, number: usize, update: &StatusUpdate);
    /// Called after the channel closes.
    fn finish(&mut self);
}

/// The first eight characters of a promise id, enough to tell rows apart.
pub fn short(id: PromiseId) -> String {
    id.to_string().chars().take(8).collect()
}

/// One line per event on stdout. Safe to pipe.
pub struct Plain;

impl Reporter for Plain {
    fn begin(&mut self, promises: &[(PromiseId, String)]) {
        println!("submitting {} task(s)", promises.len());
    }

    fn update(&mut self, number: usize, update: &StatusUpdate) {
        let line = match update {
            StatusUpdate::Started { id, agent } => {
                format!("started    [{}] by {agent}", short(*id))
            }
            StatusUpdate::Completed { id, .. } => format!("completed  [{}]", short(*id)),
            StatusUpdate::Failed { id, error } => format!("failed     [{}] {error}", short(*id)),
            StatusUpdate::TimedOut { id } => format!("timed out  [{}]", short(*id)),
            StatusUpdate::Cancelled { id } => format!("cancelled  [{}]", short(*id)),
        };
        println!("  #{number:<3} {line}");
    }

    fn finish(&mut self) {}
}

/// Discards everything. Used by tests.
#[cfg(test)]
pub struct Silent;

#[cfg(test)]
impl Reporter for Silent {
    fn begin(&mut self, _: &[(PromiseId, String)]) {}
    fn update(&mut self, _: usize, _: &StatusUpdate) {}
    fn finish(&mut self) {}
}

/// The text a live row shows for an update.
pub fn row_message(update: &StatusUpdate) -> String {
    match update {
        StatusUpdate::Started { agent, .. } => format!("running on {agent}"),
        other => match fate_of(other) {
            Some(Fate::Resolved(_)) => "resolved".to_string(),
            Some(Fate::Failed(error)) => format!("failed: {error}"),
            Some(Fate::TimedOut) => "timed out".to_string(),
            Some(Fate::Cancelled) => "cancelled".to_string(),
            None => String::new(),
        },
    }
}

/// A terminal dashboard: one spinner row per promise and an overall bar.
/// `indicatif` draws to stderr and hides itself when stderr is not a terminal.
pub struct Live {
    rows: HashMap<usize, ProgressBar>,
    overall: ProgressBar,
    multi: MultiProgress,
}

impl Live {
    pub fn new() -> Self {
        Live {
            rows: HashMap::new(),
            overall: ProgressBar::hidden(),
            multi: MultiProgress::new(),
        }
    }
}

impl Default for Live {
    fn default() -> Self {
        Self::new()
    }
}

impl Reporter for Live {
    fn begin(&mut self, promises: &[(PromiseId, String)]) {
        let row_style = ProgressStyle::with_template("{spinner:.yellow} #{prefix:<3} {wide_msg}")
            .expect("static template is valid")
            .tick_chars("|/-\\ ");
        for (i, (_, task)) in promises.iter().enumerate() {
            let bar = self.multi.add(ProgressBar::new_spinner());
            bar.set_style(row_style.clone());
            bar.set_prefix((i + 1).to_string());
            bar.set_message(format!("queued: {task}"));
            bar.enable_steady_tick(Duration::from_millis(100));
            self.rows.insert(i + 1, bar);
        }
        let overall = self.multi.add(ProgressBar::new(promises.len() as u64));
        overall.set_style(
            ProgressStyle::with_template("{bar:30.cyan/blue} {pos}/{len} finished, {elapsed}")
                .expect("static template is valid"),
        );
        self.overall = overall;
    }

    fn update(&mut self, number: usize, update: &StatusUpdate) {
        let Some(bar) = self.rows.get(&number) else {
            return;
        };
        bar.set_message(row_message(update));
        if fate_of(update).is_some() {
            bar.finish();
            self.overall.inc(1);
        }
    }

    fn finish(&mut self) {
        self.overall.finish();
    }
}

/// The table printed on stdout after every run: this is `pk status`.
pub fn print_summary(outcomes: &[Outcome]) {
    println!();
    println!("{:<4} {:<9} {:<10} TASK", "#", "ID", "STATE");
    for o in outcomes {
        let state = match &o.fate {
            Fate::Resolved(_) => "resolved",
            Fate::Failed(_) => "failed",
            Fate::TimedOut => "timed-out",
            Fate::Cancelled => "cancelled",
        };
        println!(
            "{:<4} {:<9} {:<10} {}",
            o.number,
            short(o.id),
            state,
            o.task
        );
        match &o.fate {
            Fate::Failed(reason) => println!("{:<25} reason: {reason}", ""),
            Fate::Resolved(result) => println!("{:<25} result: {result}", ""),
            _ => {}
        }
    }
    let count = |f: fn(&Fate) -> bool| outcomes.iter().filter(|o| f(&o.fate)).count();
    println!(
        "\n{} resolved, {} failed, {} timed out, {} cancelled",
        count(|f| matches!(f, Fate::Resolved(_))),
        count(|f| matches!(f, Fate::Failed(_))),
        count(|f| matches!(f, Fate::TimedOut)),
        count(|f| matches!(f, Fate::Cancelled)),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_messages_name_the_ending() {
        let id = PromiseId::new();
        assert_eq!(row_message(&StatusUpdate::TimedOut { id }), "timed out");
        assert_eq!(row_message(&StatusUpdate::Cancelled { id }), "cancelled");
        assert_eq!(
            row_message(&StatusUpdate::Completed {
                id,
                result: "x".into()
            }),
            "resolved"
        );
    }

    #[test]
    fn short_ids_are_eight_characters() {
        assert_eq!(short(PromiseId::new()).len(), 8);
    }

    #[test]
    fn the_live_view_counts_endings_without_a_terminal() {
        let mut live = Live::new();
        let id = PromiseId::new();
        live.begin(&[(id, "task".to_string())]);
        live.update(1, &StatusUpdate::Cancelled { id });
        live.finish();
        assert_eq!(live.overall.position(), 1);
    }
}
