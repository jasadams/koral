//! The edge from one stage's instance to the next stage's instances: one bounded channel
//! to each, and the rule that decides which of them gets what the instance sends.
//!
//! Rows of a keyed edge go to the instance that owns their key's group
//! ([`crate::keygroup`]), each row to one instance, so one key's rows from one upstream
//! instance stay in order on one channel. A GROUP BY's changes on a half-change edge are
//! split the same way, a change that moves a key between two owners' groups going as two
//! halves. Everything that is not a row of one key (the watermark's messages, barriers and
//! idleness) goes to every instance, in its place among the rows.

use super::{Item, Wires};
use crate::connector::SLICE_ROWS;
use crate::group::Router;
use crate::pipeline::{Msg, Rows};
use anyhow::{Result, bail};
use crossbeam_channel::Sender;

/// `rows` in slices of at most [`SLICE_ROWS`], in order: what a keyed instance takes at
/// once.
fn slices(rows: Rows) -> impl Iterator<Item = Rows> {
    let total = rows.batch.num_rows();
    let count = total.div_ceil(SLICE_ROWS).max(1);
    let mut rows = Some(rows);
    (0..count).map(move |i| {
        if count == 1 {
            return rows.take().expect("taken once");
        }
        let at = i * SLICE_ROWS;
        let rows = rows.as_ref().expect("kept while there are several");
        rows.slice(at, SLICE_ROWS.min(total - at))
    })
}

/// Split `rows` between `owners` instances by their key groups.
fn split_rows(router: &Router, rows: Rows, owners: usize) -> Result<Vec<Option<Rows>>> {
    let columns = router.columns_of(&rows.batch)?;
    let groups = router.groups_of_keys(&columns)?;
    rows.split(&groups, owners)
}

/// How an edge chooses the instance a message goes to.
#[derive(Clone)]
pub(crate) enum Route {
    /// Instance `i` of the stage before sends to instance `i` (both run at one parallelism).
    Forward(usize),
    /// A hash exchange: rows go to the owner of their key group.
    Hash(Router),
    /// A hash exchange for a GROUP BY's changes, which may be split in two halves.
    Halves(Router),
    /// Everything goes to the one instance.
    Single,
}

pub(crate) struct Exchange {
    targets: Vec<Sender<Item>>,
    route: Route,
    /// The side of a join these messages belong to; `None` for an ordinary edge.
    side: Option<usize>,
    /// Changes sent as two halves, to two owners.
    halves: u64,
}

impl Exchange {
    pub(crate) fn new(targets: Vec<Sender<Item>>, route: Route) -> Exchange {
        debug_assert!(!targets.is_empty(), "an edge leads to at least one instance");
        Exchange {
            targets,
            route,
            side: None,
            halves: 0,
        }
    }

    /// An edge whose messages carry the side of a join they belong to.
    pub(crate) fn new_side(targets: Vec<Sender<Item>>, route: Route, side: usize) -> Exchange {
        let mut exchange = Exchange::new(targets, route);
        exchange.side = Some(side);
        exchange
    }

    /// How many changes were sent as two halves.
    pub(crate) fn halves(&self) -> u64 {
        self.halves
    }

    fn item(&self, messages: Vec<Msg>) -> Item {
        match self.side {
            Some(side) => Item::Sides(messages.into_iter().map(|message| (side, message)).collect()),
            None => Item::Msgs(messages),
        }
    }

    /// Send what a stage made, in order.
    pub(crate) fn send(&mut self, wires: &Wires, messages: Vec<Msg>) -> Result<()> {
        if messages.is_empty() {
            return Ok(());
        }
        // A batch may have more rows than it was read as (`UNNEST`), so it is cut here.
        let messages: Vec<Msg> = messages
            .into_iter()
            .flat_map(|message| match message {
                Msg::Rows(rows) => slices(rows).map(Msg::Rows).collect(),
                other => vec![other],
            })
            .collect();
        let owners = self.targets.len();
        // One instance gets everything, as it did before there were several; N = 1 does
        // not hash keys either.
        if owners == 1 {
            let item = self.item(messages);
            return wires.send(&self.targets[0], item);
        }
        match &self.route {
            Route::Single => {
                let item = self.item(messages);
                return wires.send(&self.targets[0], item);
            }
            Route::Forward(at) => {
                let item = self.item(messages);
                return wires.send(&self.targets[*at], item);
            }
            Route::Hash(_) | Route::Halves(_) => {}
        }
        let mut parts: Vec<Vec<Msg>> = (0..owners).map(|_| Vec::new()).collect();
        for message in messages {
            self.split_message(message, owners, &mut parts)?;
        }
        for (owner, part) in parts.into_iter().enumerate() {
            if !part.is_empty() {
                let item = self.item(part);
                wires.send(&self.targets[owner], item)?;
            }
        }
        Ok(())
    }

    fn split_message(&mut self, message: Msg, owners: usize, parts: &mut [Vec<Msg>]) -> Result<()> {
        match message {
            Msg::Rows(rows) => {
                let router = match &self.route {
                    Route::Hash(router) | Route::Halves(router) => router,
                    _ => bail!("rows were sent on an edge that does not hash keys"),
                };
                for (owner, part) in split_rows(router, rows, owners)?.into_iter().enumerate() {
                    if let Some(part) = part {
                        parts[owner].push(Msg::Rows(part));
                    }
                }
            }
            Msg::Updates(updates) => {
                let Route::Halves(router) = &self.route else {
                    bail!("a GROUP BY's changes were sent on an edge that carries rows");
                };
                let (split, halves) = router.split_updates(updates, owners)?;
                self.halves += halves as u64;
                for (owner, part) in split.into_iter().enumerate() {
                    if !part.is_empty() {
                        parts[owner].push(Msg::Updates(part));
                    }
                }
            }
            other => {
                for part in parts.iter_mut() {
                    part.push(other.copy_of_a_watermark_message()?);
                }
            }
        }
        Ok(())
    }

    /// Pass checkpoint `epoch`'s barrier to every instance.
    pub(crate) fn barrier(&self, wires: &Wires, epoch: u64) -> Result<()> {
        for target in &self.targets {
            wires.send(target, Item::Barrier(epoch))?;
        }
        Ok(())
    }

    /// Tell every instance this one holds nobody back.
    pub(crate) fn idle(&self, wires: &Wires) -> Result<()> {
        for target in &self.targets {
            wires.send(target, Item::Idle)?;
        }
        Ok(())
    }
}

/// One side's edges out of a join branch's source instance: either to the join stage
/// itself (hashed by the join key, combined with the other direct sides of a batch) or to
/// the side's own next keyed stage.
pub(crate) enum SourceSide {
    Join(Router),
    Stage(Exchange),
}

/// The edges out of one source instance for a join branch: the direct sides share one
/// channel to each join instance, so a source batch's messages from all its sides reach a
/// join instance together; a side with its own keyed stage has its own edge.
pub(crate) struct JoinSourceOut {
    sides: Vec<SourceSide>,
    /// One channel to each instance of the join stage, for the sides that feed it
    /// directly (empty if every side goes through a stage of its own).
    join_targets: Vec<Sender<Item>>,
}

impl JoinSourceOut {
    pub(crate) fn new(sides: Vec<SourceSide>, join_targets: Vec<Sender<Item>>) -> JoinSourceOut {
        JoinSourceOut { sides, join_targets }
    }

    /// How many changes were sent as two halves.
    pub(crate) fn halves(&self) -> u64 {
        self.sides
            .iter()
            .map(|side| match side {
                SourceSide::Stage(exchange) => exchange.halves(),
                SourceSide::Join(_) => 0,
            })
            .sum()
    }

    /// Send one batch's side-tagged messages: each side's messages in their order, with
    /// all directly-fed sides' messages for a join instance in one item. A side with more
    /// rows than a slice (`UNNEST`) makes several items, the `n`th holding the `n`th slice
    /// of each side.
    ///
    /// A directly-fed side's call holds a batch's rows or its watermark messages, never
    /// both: the join stage runs a watermark message for all its sides, so one sent with a
    /// batch's first slice would run before the other sides' later slices were added.
    pub(crate) fn send_batch(&mut self, wires: &Wires, messages: Vec<(usize, Vec<Msg>)>) -> Result<()> {
        let owners = self.join_targets.len();
        // The items, in the order they are sent, each with one part for each instance.
        let mut items: Vec<Vec<Vec<(usize, Msg)>>> = Vec::new();
        let empty = || (0..owners).map(|_| Vec::new()).collect::<Vec<_>>();
        let (mut rows_sent, mut watermarks_sent) = (false, false);
        for (side, side_messages) in messages {
            if side_messages.is_empty() {
                continue;
            }
            match &mut self.sides[side] {
                SourceSide::Stage(exchange) => exchange.send(wires, side_messages)?,
                SourceSide::Join(router) => {
                    // The item the side's next slice goes in.
                    let mut at = 0;
                    for message in side_messages {
                        match message {
                            Msg::Rows(rows) => {
                                rows_sent = true;
                                for slice in slices(rows) {
                                    if items.len() <= at {
                                        items.push(empty());
                                    }
                                    let parts = &mut items[at];
                                    at += 1;
                                    if owners == 1 {
                                        parts[0].push((side, Msg::Rows(slice)));
                                        continue;
                                    }
                                    for (owner, part) in split_rows(router, slice, owners)?.into_iter().enumerate() {
                                        if let Some(part) = part {
                                            parts[owner].push((side, Msg::Rows(part)));
                                        }
                                    }
                                }
                            }
                            other => {
                                watermarks_sent = true;
                                if owners == 0 {
                                    bail!("a join side's message has no join instance to go to");
                                }
                                if items.is_empty() {
                                    items.push(empty());
                                }
                                for part in items[0].iter_mut() {
                                    part.push((side, other.copy_of_a_watermark_message()?));
                                }
                            }
                        }
                    }
                }
            }
        }
        if rows_sent && watermarks_sent {
            bail!("a join's batch of rows was sent together with a watermark message");
        }
        for parts in items {
            for (owner, part) in parts.into_iter().enumerate() {
                if !part.is_empty() {
                    wires.send(&self.join_targets[owner], Item::Sides(part))?;
                }
            }
        }
        Ok(())
    }

    /// Pass checkpoint `epoch`'s barrier to every instance this source instance feeds.
    pub(crate) fn barrier(&self, wires: &Wires, epoch: u64) -> Result<()> {
        for target in &self.join_targets {
            wires.send(target, Item::Barrier(epoch))?;
        }
        for side in &self.sides {
            if let SourceSide::Stage(exchange) = side {
                exchange.barrier(wires, epoch)?;
            }
        }
        Ok(())
    }

    /// Tell every instance this one holds nobody back.
    pub(crate) fn idle(&self, wires: &Wires) -> Result<()> {
        for target in &self.join_targets {
            wires.send(target, Item::Idle)?;
        }
        for side in &self.sides {
            if let SourceSide::Stage(exchange) = side {
                exchange.idle(wires)?;
            }
        }
        Ok(())
    }
}
