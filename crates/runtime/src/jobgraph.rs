// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from flink-runtime runtime/jobgraph/
// {OperatorID,JobEdge,DistributionPattern}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `OperatorID` as a `u128` newtype.

use std::fmt;

/// A statistically unique operator identifier.
///
/// Flink's `OperatorID` wraps two `long` halves. The Rust newtype keeps the same
/// 128 bits. `Default` is the all-zero id, unlike Flink's random constructor: the
/// composition root assigns the real id, and a random default would make tests
/// and persisted graphs irreproducible.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OperatorId(pub u128);

impl OperatorId {
    pub const fn new(value: u128) -> Self {
        Self(value)
    }

    pub const fn value(self) -> u128 {
        self.0
    }

    /// Flink `new OperatorID(byte[] bytes)`: the 16 bytes of an operator hash, the first eight
    /// as the lower part and the last eight as the upper part, each big endian, as
    /// `AbstractID(byte[])` reads them. This is how an operator's hash is its id.
    pub fn from_bytes(bytes: [u8; AbstractId::SIZE]) -> Self {
        let id = AbstractId::from_bytes(bytes);
        Self::from_parts(id.lower_part() as i64, id.upper_part() as i64)
    }

    /// Flink `AbstractID.getLowerPart`: the low 64 bits of the 128-bit
    /// value. `OperatorId` is a bare `u128`, not built on this crate's own
    /// `AbstractId`, so this is its own packing, not a conversion from that
    /// type. `Display` prints the lower part first, as Flink's
    /// `toHexString` does.
    pub const fn lower_part(self) -> i64 {
        self.0 as i64
    }

    /// Flink `AbstractID.getUpperPart`: the high 64 bits.
    pub const fn upper_part(self) -> i64 {
        (self.0 >> 64) as i64
    }

    /// The inverse of `lower_part`/`upper_part`.
    pub const fn from_parts(lower: i64, upper: i64) -> Self {
        Self(((upper as u64 as u128) << 64) | (lower as u64 as u128))
    }
}

/// Flink's `AbstractID.toHexString`: the lower part first, then the upper part, each
/// as 16 big-endian hex digits.
impl fmt::Display for OperatorId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{:016x}{:016x}",
            self.lower_part() as u64,
            self.upper_part() as u64
        )
    }
}

/// Flink `AbstractID`: a 128-bit identifier in two 64-bit halves.
///
/// The byte layout matches upstream: the lower half occupies the first eight
/// bytes and the upper half the last eight. Ordering follows Java's signed
/// comparison of the upper half, then the lower half, so the ported
/// `AbstractIDTest` compare cases hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AbstractId {
    lower: u64,
    upper: u64,
}

impl AbstractId {
    /// The id size in bytes (`2 * 8` in upstream).
    pub const SIZE: usize = 16;

    /// Constructs a random id from the operating-system random source.
    pub fn new_random() -> Self {
        let mut bytes = [0u8; Self::SIZE];
        getrandom::fill(&mut bytes).expect("the operating-system random source is available");
        Self::from_bytes(bytes)
    }

    /// Constructs an id from its two halves, as upstream's two-argument
    /// constructor does.
    pub const fn from_parts(lower: u64, upper: u64) -> Self {
        Self { lower, upper }
    }

    /// Constructs an id from exactly 16 bytes.
    pub fn from_bytes(bytes: [u8; Self::SIZE]) -> Self {
        let mut lower = [0u8; 8];
        let mut upper = [0u8; 8];
        lower.copy_from_slice(&bytes[..8]);
        upper.copy_from_slice(&bytes[8..]);
        Self {
            lower: u64::from_be_bytes(lower),
            upper: u64::from_be_bytes(upper),
        }
    }

    /// Parses a 32-character hexadecimal id.
    pub fn from_hex_string(hex: &str) -> Result<Self, String> {
        if hex.len() != Self::SIZE * 2 {
            return Err(format!(
                "hex string must contain {} characters",
                Self::SIZE * 2
            ));
        }
        let mut bytes = [0u8; Self::SIZE];
        for (index, chunk) in hex.as_bytes().chunks_exact(2).enumerate() {
            let text = std::str::from_utf8(chunk).map_err(|_| "hex string is not ASCII")?;
            bytes[index] = u8::from_str_radix(text, 16).map_err(|_| "hex string is invalid")?;
        }
        Ok(Self::from_bytes(bytes))
    }

    /// The lower 64 bits.
    pub const fn lower_part(self) -> u64 {
        self.lower
    }

    /// The upper 64 bits.
    pub const fn upper_part(self) -> u64 {
        self.upper
    }

    /// The 16 underlying bytes, lower half first.
    pub fn bytes(self) -> [u8; Self::SIZE] {
        let mut bytes = [0u8; Self::SIZE];
        bytes[..8].copy_from_slice(&self.lower.to_be_bytes());
        bytes[8..].copy_from_slice(&self.upper.to_be_bytes());
        bytes
    }

    /// The stable hexadecimal representation used by paths and logs.
    pub fn to_hex_string(self) -> String {
        let mut out = String::with_capacity(Self::SIZE * 2);
        for byte in self.bytes() {
            use std::fmt::Write;
            let _ = write!(out, "{byte:02x}");
        }
        out
    }
}

impl PartialOrd for AbstractId {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for AbstractId {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.upper as i64, self.lower as i64).cmp(&(other.upper as i64, other.lower as i64))
    }
}

impl fmt::Display for AbstractId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_hex_string())
    }
}

/// Flink's `JobVertexID`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobVertexId(AbstractId);

impl JobVertexId {
    pub fn new_random() -> Self {
        Self(AbstractId::new_random())
    }

    pub const fn from_parts(lower: u64, upper: u64) -> Self {
        Self(AbstractId::from_parts(lower, upper))
    }

    pub fn from_bytes(bytes: [u8; AbstractId::SIZE]) -> Self {
        Self(AbstractId::from_bytes(bytes))
    }

    pub fn from_hex_string(hex: &str) -> Result<Self, String> {
        AbstractId::from_hex_string(hex).map(Self)
    }

    pub fn to_hex_string(self) -> String {
        self.0.to_hex_string()
    }

    /// The underlying abstract id.
    pub const fn inner(self) -> AbstractId {
        self.0
    }

    pub fn bytes(self) -> [u8; AbstractId::SIZE] {
        self.0.bytes()
    }
}

impl fmt::Display for JobVertexId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Flink `DistributionPattern`: which producer subtasks connect to which
/// consumer subtasks of an edge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistributionPattern {
    /// Every producer subtask connects to every consumer subtask.
    AllToAll,
    /// Every producer subtask connects to one or more consumer subtasks.
    Pointwise,
}

/// Flink `JobEdge`, restricted to the source vertex and distribution pattern
/// `DefaultCheckpointPlanCalculator` needs. Flink's edge also carries the
/// intermediate result and result-partition type, which the narrow checkpoint
/// plan view in `checkpoint::plan` does not need.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobEdge {
    source_job_vertex_id: JobVertexId,
    distribution_pattern: DistributionPattern,
}

impl JobEdge {
    pub const fn new(
        source_job_vertex_id: JobVertexId,
        distribution_pattern: DistributionPattern,
    ) -> Self {
        Self {
            source_job_vertex_id,
            distribution_pattern,
        }
    }

    /// Flink's `JobEdge::getSource().getProducer().getID()`.
    pub const fn source_job_vertex_id(&self) -> JobVertexId {
        self.source_job_vertex_id
    }

    /// Flink's `JobEdge::getDistributionPattern`.
    pub const fn distribution_pattern(&self) -> DistributionPattern {
        self.distribution_pattern
    }
}

/// Flink `ExecutionState`: the lifecycle state of a task execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ExecutionState {
    Created,
    Scheduled,
    Deploying,
    Running,
    Finished,
    Canceling,
    Canceled,
    Failed,
    Reconciling,
    Initializing,
}

impl fmt::Display for ExecutionState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Created => "CREATED",
            Self::Scheduled => "SCHEDULED",
            Self::Deploying => "DEPLOYING",
            Self::Running => "RUNNING",
            Self::Finished => "FINISHED",
            Self::Canceling => "CANCELING",
            Self::Canceled => "CANCELED",
            Self::Failed => "FAILED",
            Self::Reconciling => "RECONCILING",
            Self::Initializing => "INITIALIZING",
        })
    }
}

impl ExecutionState {
    /// Whether this is a terminal state (`FINISHED`, `CANCELED` or `FAILED`).
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Finished | Self::Canceled | Self::Failed)
    }
}

/// Flink `JobStatus`: the lifecycle state of a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum JobStatus {
    Initializing,
    Created,
    Running,
    Failing,
    Failed,
    Cancelling,
    Canceled,
    Finished,
    Restarting,
    Suspended,
    Reconciling,
}

impl JobStatus {
    /// Flink's globally terminal states (`FAILED`, `CANCELED`, `FINISHED`).
    pub const fn is_globally_terminal(self) -> bool {
        matches!(self, Self::Failed | Self::Canceled | Self::Finished)
    }

    /// Flink's locally terminal states; `SUSPENDED` is locally but not globally terminal.
    pub const fn is_terminal(self) -> bool {
        self.is_globally_terminal() || matches!(self, Self::Suspended)
    }
}
