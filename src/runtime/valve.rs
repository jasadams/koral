//! The watermark valve of an instance that reads several channels (Flink's
//! `StatusWatermarkValve`, section 5 of the design).
//!
//! Each input channel has a watermark: the last one its upstream instance sent. An
//! instance's watermark is the lowest over the channels that are not idle; a row from one
//! channel is judged against the lower of its own stamp and every other active channel's
//! watermark. With one channel the valve is the identity: the row's stamp and the
//! watermark messages pass untouched, which is what one core does.

use crate::pipeline::Rows;
use datafusion::arrow::array::Int64Array;

/// One instance's input channels' watermarks.
pub(crate) struct Valve {
    watermarks: Vec<i64>,
    idle: Vec<bool>,
}

impl Valve {
    /// `channels` inputs, each starting at `start`: what a restart stored for the
    /// instance, so rows after it are judged as the uninterrupted run would have judged
    /// them, not against the beginning of time.
    pub fn new(channels: usize, start: i64) -> Self {
        Valve {
            watermarks: vec![start; channels],
            idle: vec![false; channels],
        }
    }

    pub fn single(&self) -> bool {
        self.watermarks.len() == 1
    }

    /// The lowest of one value per channel over the channels that are not idle. When every
    /// channel is idle, the highest, so what they held back is released.
    pub fn target_for(&self, values: &[i64]) -> i64 {
        let active = values
            .iter()
            .zip(&self.idle)
            .filter(|(_, idle)| !**idle)
            .map(|(w, _)| *w)
            .min();
        active.unwrap_or_else(|| values.iter().copied().max().unwrap_or(i64::MIN))
    }

    /// The instance's watermark: the lowest of the channels that are not idle. When every
    /// channel is idle, the highest, so what they held back is released.
    pub fn instance(&self) -> i64 {
        self.target_for(&self.watermarks)
    }

    /// Channel `c` now has watermark `watermark` (a field set or set back: not necessarily
    /// higher than before, which only a scoped set lowers).
    pub fn set(&mut self, c: usize, watermark: i64) {
        self.watermarks[c] = watermark;
    }

    /// Every channel is at least at `watermark`: after a restart ran what it had stored, the
    /// stage stands there, and a channel's watermark set below it would lower the stage's.
    pub fn lift(&mut self, watermark: i64) {
        for w in &mut self.watermarks {
            *w = (*w).max(watermark);
        }
    }

    /// Channel `c` reached `watermark`: never lower than it was.
    pub fn reach(&mut self, c: usize, watermark: i64) {
        self.watermarks[c] = self.watermarks[c].max(watermark);
    }

    /// Channel `c` is idle: its upstream instance has no input and holds nobody back.
    pub fn set_idle(&mut self, c: usize) {
        self.idle[c] = true;
    }

    /// The lowest watermark of the other channels that are not idle.
    fn others(&self, c: usize) -> Option<i64> {
        self.watermarks
            .iter()
            .zip(&self.idle)
            .enumerate()
            .filter(|(i, (_, idle))| *i != c && !**idle)
            .map(|(_, (w, _))| *w)
            .min()
    }

    /// Judge the rows of channel `c`: each against the lower of its stamp and the other
    /// active channels' watermarks. With no other active channel, nothing changes.
    pub fn judge(&self, c: usize, rows: &mut Rows) {
        let (Some(others), Some(stamps)) = (self.others(c), &rows.watermarks) else {
            return;
        };
        rows.watermarks = Some(Int64Array::from_iter_values(
            stamps.iter().map(|s| s.unwrap_or(i64::MIN).min(others)),
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::RecordBatch;

    fn rows(stamps: &[i64]) -> Rows {
        Rows {
            batch: RecordBatch::new_empty(std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty())),
            times: None,
            watermarks: Some(Int64Array::from(stamps.to_vec())),
            judged: None,
        }
    }

    #[test]
    fn one_channel_is_the_identity() {
        let mut valve = Valve::new(1, 5);
        assert!(valve.single());
        assert_eq!(valve.instance(), 5);
        let mut r = rows(&[1, 9]);
        valve.judge(0, &mut r);
        assert_eq!(r.watermarks.unwrap().values().to_vec(), vec![1, 9]);
        valve.set(0, 7);
        assert_eq!(valve.instance(), 7);
    }

    #[test]
    fn the_instance_watermark_is_the_lowest_active_channel_and_rows_are_judged_by_the_others() {
        let mut valve = Valve::new(3, i64::MIN);
        valve.reach(0, 50);
        valve.reach(1, 30);
        assert_eq!(valve.instance(), i64::MIN, "a channel with no watermark holds it back");
        valve.set_idle(2);
        assert_eq!(valve.instance(), 30, "an idle channel does not");
        let mut r = rows(&[100, 10]);
        valve.judge(0, &mut r);
        // Channel 1's watermark (30) caps the stamp of channel 0's rows; the idle channel is ignored.
        assert_eq!(r.watermarks.unwrap().values().to_vec(), vec![30, 10]);
        valve.reach(2, 40);
        assert_eq!(valve.instance(), 30, "an idle channel's watermark does not count");
    }

    #[test]
    fn a_lifted_valve_has_no_channel_below_the_stage() {
        let mut valve = Valve::new(2, 10);
        valve.reach(0, 40);
        valve.lift(30);
        assert_eq!(valve.instance(), 30, "the lowest channel was lifted");
        valve.lift(5);
        assert_eq!(valve.instance(), 30, "a lift never lowers");
        valve.set(1, 35);
        assert_eq!(valve.instance(), 35);
    }

    #[test]
    fn when_every_channel_is_idle_the_highest_watermark_is_released() {
        let mut valve = Valve::new(2, i64::MIN);
        valve.reach(0, 5);
        valve.reach(1, 9);
        valve.set_idle(0);
        valve.set_idle(1);
        assert_eq!(valve.instance(), 9);
    }

    #[test]
    fn a_channel_watermark_set_back_is_lowered_but_one_that_reached_never_is() {
        let mut valve = Valve::new(1, 10);
        valve.reach(0, 3);
        assert_eq!(valve.instance(), 10);
        valve.set(0, 3);
        assert_eq!(valve.instance(), 3);
    }
}
