//! Part 18: what a promise costs.
//!
//! Two pieces. [`Ledger`] reads the per-promise timing that Part 14 recorded in
//! the store and totals it with the Part 9 [`ComputeMillis`] newtype. [`Model`]
//! turns a measured [`Usage`] (CPU time, wall time, peak memory) into an
//! estimated dollar cost and an estimated carbon figure, using the constants in
//! `bench/model.json`. The Python baseline reads the same file, so both sides of
//! the comparison are priced by one set of assumptions.

use std::time::Duration;

use promisekeeper::{ComputeMillis, PromiseId, PromiseState, SharedStore};
use serde::Deserialize;

/// Prices and energy coefficients, loaded from `bench/model.json`.
#[derive(Debug, Clone, Deserialize)]
pub struct Model {
    pub as_of: String,
    pub provider: String,
    pub price_per_vcpu_second_usd: f64,
    pub price_per_gib_second_usd: f64,
    pub cpu_watts_min: f64,
    pub cpu_watts_max: f64,
    pub memory_kwh_per_gb_hour: f64,
    pub pue: f64,
    pub grid_g_co2e_per_kwh: f64,
    pub reserved_vcpus: f64,
    pub reserved_gib: f64,
}

/// What one run consumed, as measured by the operating system.
#[derive(Debug, Clone, Copy)]
pub struct Usage {
    pub cpu: Duration,
    pub wall: Duration,
    pub peak_gib: f64,
}

/// Estimated cost and operational carbon for one [`Usage`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Estimate {
    /// Bill for the reserved instance (vCPUs and GiB) for the whole wall time.
    pub reserved_cost_usd: f64,
    /// Price of the CPU seconds actually burned plus peak memory over wall time.
    pub attributed_cost_usd: f64,
    /// Operational energy of the reserved instance, PUE included.
    pub energy_kwh: f64,
    /// Operational carbon: energy times grid intensity. Embodied carbon is excluded.
    pub carbon_g: f64,
    /// The part of `carbon_g` that scales with CPU load (above the idle floor).
    pub dynamic_carbon_g: f64,
}

impl Model {
    pub fn from_json(text: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(text)
    }

    /// The model file that ships with this part.
    pub fn embedded() -> Self {
        Self::from_json(include_str!("../../bench/model.json")).expect("bench/model.json is valid")
    }

    /// Whether the run used more CPU than the reserved instance has. The
    /// estimate would understate its load, so callers should not report it.
    pub fn exceeds_reservation(&self, usage: Usage) -> bool {
        usage.cpu.as_secs_f64() > usage.wall.as_secs_f64() * self.reserved_vcpus * 1.05
    }

    pub fn estimate(&self, usage: Usage) -> Estimate {
        let cpu_s = usage.cpu.as_secs_f64();
        let wall_s = usage.wall.as_secs_f64();
        let wall_h = wall_s / 3600.0;
        let utilization = if wall_s > 0.0 {
            (cpu_s / (wall_s * self.reserved_vcpus)).min(1.0)
        } else {
            0.0
        };

        let reserved_cost_usd = wall_s
            * (self.reserved_vcpus * self.price_per_vcpu_second_usd
                + self.reserved_gib * self.price_per_gib_second_usd);
        let attributed_cost_usd = cpu_s * self.price_per_vcpu_second_usd
            + usage.peak_gib * wall_s * self.price_per_gib_second_usd;

        let span = self.cpu_watts_max - self.cpu_watts_min;
        let cpu_kwh =
            self.reserved_vcpus * (self.cpu_watts_min + utilization * span) * wall_h / 1000.0;
        let memory_kwh = self.memory_kwh_per_gb_hour * self.reserved_gib * wall_h;
        let energy_kwh = (cpu_kwh + memory_kwh) * self.pue;
        let dynamic_kwh = self.reserved_vcpus * utilization * span * wall_h / 1000.0 * self.pue;

        Estimate {
            reserved_cost_usd,
            attributed_cost_usd,
            energy_kwh,
            carbon_g: energy_kwh * self.grid_g_co2e_per_kwh,
            dynamic_carbon_g: dynamic_kwh * self.grid_g_co2e_per_kwh,
        }
    }
}

/// How the promises in a run ended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    pub resolved: u64,
    pub failed: u64,
    pub timed_out: u64,
    pub other: u64,
}

/// The engine's own account of a run: the sum of every promise's busy time
/// (Part 14's `PromiseTiming`), the sum of their wall time, and how they ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ledger {
    pub promises: u64,
    pub busy: Duration,
    pub wall: Duration,
    pub tally: Tally,
}

impl Ledger {
    /// Busy time as the Part 9 compute newtype, in whole milliseconds.
    pub fn busy_millis(&self) -> ComputeMillis {
        ComputeMillis::new(self.busy.as_millis() as u64)
    }

    /// Read the store once and total every listed promise.
    pub async fn collect(store: &SharedStore, ids: &[PromiseId]) -> Ledger {
        let guard = store.read().await;
        let mut ledger = Ledger {
            promises: 0,
            busy: Duration::ZERO,
            wall: Duration::ZERO,
            tally: Tally::default(),
        };
        for id in ids {
            ledger.promises += 1;
            if let Some(timing) = guard.timing(id) {
                ledger.busy += timing.busy;
                ledger.wall += timing.wall;
            }
            match guard.get(id).map(|p| p.state()) {
                Some(PromiseState::Resolved { .. }) => ledger.tally.resolved += 1,
                Some(PromiseState::Failed { .. }) => ledger.tally.failed += 1,
                Some(PromiseState::TimedOut { .. }) => ledger.tally.timed_out += 1,
                _ => ledger.tally.other += 1,
            }
        }
        ledger
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(left: f64, right: f64, tolerance: f64) {
        assert!((left - right).abs() <= tolerance, "{left} vs {right}");
    }

    #[test]
    fn the_embedded_model_parses() {
        let model = Model::embedded();
        assert_eq!(model.pue, 1.1);
        assert_eq!(model.grid_g_co2e_per_kwh, 413.0);
    }

    #[test]
    fn a_half_busy_second_matches_the_hand_calculation() {
        let usage = Usage {
            cpu: Duration::from_millis(500),
            wall: Duration::from_secs(1),
            peak_gib: 0.1,
        };
        let estimate = Model::embedded().estimate(usage);
        // 1 s x (1 vCPU x 0.000018 + 0.5 GiB x 0.000002)
        approx(estimate.reserved_cost_usd, 0.000019, 1e-12);
        // 0.5 s x 0.000018 + 0.1 GiB x 1 s x 0.000002
        approx(estimate.attributed_cost_usd, 0.0000092, 1e-12);
        // ((0.71 + 0.5 x 3.55) W + 0.000392 x 0.5 kW) over 1/3600 h, x 1.1 PUE
        approx(estimate.energy_kwh, 8.19194e-7, 1e-11);
        approx(estimate.carbon_g, 3.3834e-4, 1e-7);
        // 0.5 x 3.55 W over 1/3600 h, x 1.1 PUE, x 413 g/kWh
        approx(estimate.dynamic_carbon_g, 2.2400e-4, 1e-7);
    }

    #[test]
    fn an_idle_run_has_no_dynamic_carbon_but_still_has_a_floor() {
        let usage = Usage {
            cpu: Duration::ZERO,
            wall: Duration::from_secs(10),
            peak_gib: 0.0,
        };
        let estimate = Model::embedded().estimate(usage);
        assert_eq!(estimate.dynamic_carbon_g, 0.0);
        assert!(estimate.carbon_g > 0.0);
    }

    #[test]
    fn a_run_that_needs_more_than_the_reservation_is_flagged() {
        let model = Model::embedded();
        let multi = Usage {
            cpu: Duration::from_secs(3),
            wall: Duration::from_secs(1),
            peak_gib: 0.1,
        };
        assert!(model.exceeds_reservation(multi));
        let single = Usage {
            cpu: Duration::from_millis(900),
            wall: Duration::from_secs(1),
            peak_gib: 0.1,
        };
        assert!(!model.exceeds_reservation(single));
    }

    #[test]
    fn a_zero_wall_time_does_not_divide_by_zero() {
        let usage = Usage {
            cpu: Duration::ZERO,
            wall: Duration::ZERO,
            peak_gib: 0.0,
        };
        let estimate = Model::embedded().estimate(usage);
        assert_eq!(estimate.carbon_g, 0.0);
    }
}
