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
use crate::group::Router;
use crate::pipeline::{Msg, Rows};
use anyhow::{Result, bail};
use crossbeam_channel::Sender;
use std::time::Instant;

/// Split `rows` between `owners` instances by their key groups, timing only the key-group
/// computation (encoding and hashing the routing key, not evaluating its expressions).
fn split_rows(router: &Router, rows: Rows, owners: usize, hash_nanos: &mut u64) -> Result<Vec<Option<Rows>>> {
    let columns = router.columns_of(&rows.batch)?;
    let started = Instant::now();
    let groups = router.groups_of_keys(&columns)?;
    *hash_nanos += started.elapsed().as_nanos() as u64;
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
    /// Nanoseconds spent hashing keys to choose instances.
    hash_nanos: u64,
}

impl Exchange {
    pub(crate) fn new(targets: Vec<Sender<Item>>, route: Route) -> Exchange {
        debug_assert!(!targets.is_empty(), "an edge leads to at least one instance");
        Exchange {
            targets,
            route,
            side: None,
            halves: 0,
            hash_nanos: 0,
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

    /// Nanoseconds spent hashing keys on this exchange.
    pub(crate) fn hash_nanos(&self) -> u64 {
        self.hash_nanos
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
                for (owner, part) in split_rows(router, rows, owners, &mut self.hash_nanos)?
                    .into_iter()
                    .enumerate()
                {
                    if let Some(part) = part {
                        parts[owner].push(Msg::Rows(part));
                    }
                }
            }
            Msg::Updates(updates) => {
                let Route::Halves(router) = &self.route else {
                    bail!("a GROUP BY's changes were sent on an edge that carries rows");
                };
                let (split, halves, hash_nanos) = router.split_updates(updates, owners)?;
                self.halves += halves as u64;
                self.hash_nanos += hash_nanos;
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
    /// Nanoseconds spent hashing keys to route rows to join instances.
    hash_nanos: u64,
}

impl JoinSourceOut {
    pub(crate) fn new(sides: Vec<SourceSide>, join_targets: Vec<Sender<Item>>) -> JoinSourceOut {
        JoinSourceOut {
            sides,
            join_targets,
            hash_nanos: 0,
        }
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

    /// Nanoseconds spent hashing keys on this instance's edges.
    pub(crate) fn hash_nanos(&self) -> u64 {
        self.hash_nanos
            + self
                .sides
                .iter()
                .map(|side| match side {
                    SourceSide::Stage(exchange) => exchange.hash_nanos(),
                    SourceSide::Join(_) => 0,
                })
                .sum::<u64>()
    }

    /// Send one batch's side-tagged messages: each side's messages in their order, with
    /// all directly-fed sides' messages for a join instance in one item.
    pub(crate) fn send_batch(&mut self, wires: &Wires, messages: Vec<(usize, Vec<Msg>)>) -> Result<()> {
        let owners = self.join_targets.len();
        let mut parts: Vec<Vec<(usize, Msg)>> = (0..owners).map(|_| Vec::new()).collect();
        for (side, side_messages) in messages {
            if side_messages.is_empty() {
                continue;
            }
            match &mut self.sides[side] {
                SourceSide::Stage(exchange) => exchange.send(wires, side_messages)?,
                SourceSide::Join(router) => {
                    for message in side_messages {
                        match message {
                            Msg::Rows(rows) => {
                                if owners == 1 {
                                    parts[0].push((side, Msg::Rows(rows)));
                                    continue;
                                }
                                for (owner, part) in split_rows(router, rows, owners, &mut self.hash_nanos)?
                                    .into_iter()
                                    .enumerate()
                                {
                                    if let Some(part) = part {
                                        parts[owner].push((side, Msg::Rows(part)));
                                    }
                                }
                            }
                            other => {
                                if owners == 0 {
                                    bail!("a join side's message has no join instance to go to");
                                }
                                for part in parts.iter_mut() {
                                    part.push((side, other.copy_of_a_watermark_message()?));
                                }
                            }
                        }
                    }
                }
            }
        }
        for (owner, part) in parts.into_iter().enumerate() {
            if !part.is_empty() {
                wires.send(&self.join_targets[owner], Item::Sides(part))?;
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
