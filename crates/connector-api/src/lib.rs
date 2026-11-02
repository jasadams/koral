//! Deterministic configuration/schema/capability binding and explicit frozen factories.
#![forbid(unsafe_code)]
use koral_checkpoint::*;
use koral_operator_api::*;
use koral_types::*;
use std::{
    collections::BTreeMap,
    sync::Arc,
    task::{Context, Poll},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigValue {
    Text(String),
    Integer(i64),
    Boolean(bool),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigType {
    Text,
    Integer,
    Boolean,
}
#[derive(Clone, Debug)]
pub struct ConfigField {
    pub name: String,
    pub kind: ConfigType,
    pub required: bool,
}
#[derive(Clone, Debug)]
pub struct ConfigSchema {
    fields: Vec<ConfigField>,
    max_bytes: usize,
    fingerprint: Fingerprint,
    operational: Vec<String>,
}
/// Immutable validated configuration, with a computed canonical fingerprint.
/// Debug intentionally redacts configuration contents (which may contain secrets).
#[derive(Clone)]
pub struct ValidatedConfig {
    values: BTreeMap<String, ConfigValue>,
    fingerprint: Fingerprint,
    schema: Fingerprint,
    recovery: Fingerprint,
}
impl std::fmt::Debug for ValidatedConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValidatedConfig")
            .field("values", &"[redacted]")
            .finish()
    }
}
impl ValidatedConfig {
    pub fn get(&self, name: &str) -> Option<&ConfigValue> {
        self.values.get(name)
    }
    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }
    pub fn recovery_fingerprint(&self) -> Fingerprint {
        self.recovery
    }
}
impl ConfigSchema {
    pub fn new(mut fields: Vec<ConfigField>, max_bytes: usize) -> Result<Self, Invalid> {
        let mut names = std::collections::BTreeSet::new();
        if fields
            .iter()
            .any(|f| f.name.is_empty() || !names.insert(&f.name))
        {
            return Err(Invalid::Identity);
        }
        drop(names);
        // Named fields are a set, not declaration-order semantics.
        fields.sort_by(|a, b| a.name.cmp(&b.name));
        let fingerprint = config_policy_identity(None, &fields, max_bytes, &[]);
        Ok(Self {
            fields,
            max_bytes,
            fingerprint,
            operational: vec![],
        })
    }
    /// Connector-owned policy. Only the schema retained by the definition may
    /// declare operational fields; `check` rejects caller-created alternatives.
    /// All fields are recovery-semantic unless explicitly listed here.
    pub fn for_connector(
        owner: ComponentType,
        fields: Vec<ConfigField>,
        max_bytes: usize,
        mut operational: Vec<String>,
    ) -> Result<Self, Invalid> {
        let mut schema = Self::new(fields, max_bytes)?;
        operational.sort();
        if operational.windows(2).any(|w| w[0] == w[1])
            || operational
                .iter()
                .any(|name| !schema.fields.iter().any(|f| &f.name == name))
        {
            return Err(Invalid::Schema);
        }
        schema.fingerprint =
            config_policy_identity(Some(owner), &schema.fields, max_bytes, &operational);
        schema.operational = operational;
        Ok(schema)
    }
    pub fn check(&self, config: &ValidatedConfig) -> Result<(), Invalid> {
        if config.schema != self.fingerprint {
            return Err(Invalid::Schema);
        }
        Ok(())
    }
    /// No I/O. Unknown keys, wrong types and excess size reject before binding.
    pub fn validate(
        &self,
        values: BTreeMap<String, ConfigValue>,
    ) -> Result<ValidatedConfig, Invalid> {
        if values.len() > self.fields.len() {
            return Err(Invalid::Unsupported);
        }
        for field in &self.fields {
            if field.required && !values.contains_key(&field.name) {
                return Err(Invalid::Schema);
            }
        }
        let mut size = b"koral-config-recovery-v2".len() + 32 + 8;
        if size > self.max_bytes {
            return Err(Invalid::Bounds);
        }
        for (key, value) in &values {
            let field = self
                .fields
                .iter()
                .find(|f| &f.name == key)
                .ok_or(Invalid::Unsupported)?;
            let (kind, bytes) = match value {
                ConfigValue::Text(s) => (ConfigType::Text, s.len()),
                ConfigValue::Integer(_) => (ConfigType::Integer, 8),
                ConfigValue::Boolean(_) => (ConfigType::Boolean, 1),
            };
            if kind != field.kind {
                return Err(Invalid::Schema);
            }
            size = size
                .checked_add(key.len())
                .and_then(|n| n.checked_add(bytes))
                .and_then(|n| n.checked_add(17))
                .ok_or(Invalid::Bounds)?;
            if size > self.max_bytes {
                return Err(Invalid::Bounds);
            }
        }
        let fingerprint =
            config_values_identity(b"koral-config-exact-v2", self.fingerprint, &values, &[]);
        let recovery = config_values_identity(
            b"koral-config-recovery-v2",
            self.fingerprint,
            &values,
            &self.operational,
        );
        Ok(ValidatedConfig {
            values,
            fingerprint,
            schema: self.fingerprint,
            recovery,
        })
    }
}
mod identity;
use identity::{config_policy_identity, config_values_identity};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Boundedness {
    Bounded,
    Unbounded,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeMode {
    Append,
    KeyedUpsert(Vec<FieldId>),
    CompleteReplace(Vec<FieldId>),
}
impl ChangeMode {
    /// Reject unsupported changes before admission; never approximate updates as appends.
    pub fn validate_batch(&self, batch: &ChangeBatch) -> Result<(), Invalid> {
        check_keys(self, batch.schema())?;
        if *self == Self::Append
            && batch
                .changes()
                .iter()
                .flat_map(|c| &c.transitions)
                .any(|t| t.before.is_some() || t.after.is_none())
        {
            return Err(Invalid::Unsupported);
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Replay {
    None,
    StableInputRequired,
    RetainedLogRequired,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentitySupport {
    AttemptLocal,
    ReplayStableGenerated,
    PreservedExternal,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockSupport {
    None,
    PreservedTrigger,
    PreservedTriggerAndProgress,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Visibility {
    NonTransactional,
    AtomicPerPreparation,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Durability {
    Process,
    Host,
    SharedExternal,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Commitment {
    None,
    RecoverableMarker,
    RecoverableTransaction,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fencing {
    ExclusiveOwner,
    ExternalProducer,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Factory restore support; legal common artifact envelopes may be Unsupported
/// for an InlineOnly binding, but must never be blindly cast or panic.
pub enum RecoveryRepresentation {
    InlineOnly,
    InlineOrArtifacts,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Requirement {
    pub name: String,
    pub value: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceProfile {
    pub recovery: RecoveryRepresentation,
    pub boundedness: Boundedness,
    pub replay: Replay,
    pub changes: ChangeMode,
    pub identities: IdentitySupport,
    pub clocks: ClockSupport,
    pub capture: bool,
    pub prerequisites: Vec<Requirement>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SinkProfile {
    pub recovery: RecoveryRepresentation,
    pub changes: ChangeMode,
    pub recoverable_writer: bool,
    pub commitment: Commitment,
    pub visibility: Visibility,
    pub durability: Durability,
    pub fencing: Fencing,
    pub gate_until_acknowledged: bool,
    pub prerequisites: Vec<Requirement>,
}
mod profiles;
pub use profiles::*;
impl SinkProfile {
    pub fn validate(&self) -> Result<(), Invalid> {
        if self.visibility == Visibility::AtomicPerPreparation
            && self.commitment != Commitment::RecoverableTransaction
        {
            return Err(Invalid::Unsupported);
        }
        if self.commitment != Commitment::None
            && (!self.recoverable_writer || !self.gate_until_acknowledged)
        {
            return Err(Invalid::Unsupported);
        }
        if self.commitment == Commitment::RecoverableTransaction
            && self.fencing != Fencing::ExternalProducer
        {
            return Err(Invalid::Unsupported);
        }
        Ok(())
    }
}
fn check_keys(mode: &ChangeMode, schema: &BoundSchema) -> Result<(), Invalid> {
    let keys = match mode {
        ChangeMode::Append => return Ok(()),
        ChangeMode::KeyedUpsert(k) | ChangeMode::CompleteReplace(k) => k,
    };
    let mut seen = std::collections::BTreeSet::new();
    if keys.is_empty() {
        return Err(Invalid::Schema);
    }
    for key in keys {
        let index = schema
            .fields()
            .iter()
            .position(|id| id == key)
            .ok_or(Invalid::Schema)?;
        let field = schema.arrow().field(index);
        if !seen.insert(key) || field.is_nullable() || field.data_type().is_nested() {
            return Err(Invalid::Schema);
        }
    }
    Ok(())
}
#[derive(Clone, Debug)]
pub struct BindingIdentity {
    pub component_type: ComponentType,
    pub version: u32,
    pub layout: u32,
    pub format: Fingerprint,
}
#[derive(Clone, Debug)]
pub struct BindingDescriptor<P> {
    identity: BindingIdentity,
    config: ValidatedConfig,
    schema: Arc<BoundSchema>,
    profile: P,
    fingerprint: Fingerprint,
    recovery: Fingerprint,
}
impl<P> BindingDescriptor<P> {
    pub fn schema(&self) -> &Arc<BoundSchema> {
        &self.schema
    }
    pub fn profile(&self) -> &P {
        &self.profile
    }
    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }
    /// Durable compatibility, distinct from the exact frozen attempt fingerprint.
    pub fn recovery_fingerprint(&self) -> Fingerprint {
        self.recovery
    }
    pub fn identity(&self) -> &BindingIdentity {
        &self.identity
    }
    pub fn config(&self) -> &ValidatedConfig {
        &self.config
    }
}
pub type SourceBinding = BindingDescriptor<SourceProfile>;
pub type SinkBinding = BindingDescriptor<SinkProfile>;
fn descriptor<P: CapabilityProfile>(
    identity: BindingIdentity,
    config: ValidatedConfig,
    schema: Arc<BoundSchema>,
    profile: P,
) -> Result<BindingDescriptor<P>, Invalid> {
    if identity.version == 0 || identity.layout == 0 {
        return Err(Invalid::Version);
    }
    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"koral-binding-recovery-v2");
    bytes.extend_from_slice(&identity.component_type.0.to_le_bytes());
    bytes.extend_from_slice(&identity.version.to_le_bytes());
    bytes.extend_from_slice(&identity.layout.to_le_bytes());
    bytes.extend_from_slice(identity.format.bytes());
    bytes.extend_from_slice(config.recovery_fingerprint().bytes());
    bytes.extend_from_slice(schema.fingerprint().bytes());
    profile.encode_identity(&mut bytes)?;
    let recovery = Fingerprint::of(&bytes);
    let mut exact = b"koral-binding-exact-v2".to_vec();
    exact.extend_from_slice(recovery.bytes());
    exact.extend_from_slice(config.fingerprint().bytes());
    Ok(BindingDescriptor {
        identity,
        config,
        schema,
        profile,
        fingerprint: Fingerprint::of(&exact),
        recovery,
    })
}
impl SourceBinding {
    pub fn bind(
        identity: BindingIdentity,
        config: ValidatedConfig,
        schema: Arc<BoundSchema>,
        requested: SourceProfile,
        offered: &[SourceProfile],
        verified: &[Requirement],
    ) -> Result<Self, Invalid> {
        requested.validate_profile(&schema)?;
        if !profiles::offered_contains(&requested, offered, &schema)?
            || !requested.prerequisites.iter().all(|r| verified.contains(r))
        {
            return Err(Invalid::Unsupported);
        }
        descriptor(identity, config, schema, requested)
    }
}
impl SinkBinding {
    pub fn bind(
        identity: BindingIdentity,
        config: ValidatedConfig,
        schema: Arc<BoundSchema>,
        requested: SinkProfile,
        offered: &[SinkProfile],
        verified: &[Requirement],
    ) -> Result<Self, Invalid> {
        requested.validate_profile(&schema)?;
        if !profiles::offered_contains(&requested, offered, &schema)?
            || !requested.prerequisites.iter().all(|r| verified.contains(r))
        {
            return Err(Invalid::Unsupported);
        }
        descriptor(identity, config, schema, requested)
    }
}

#[derive(Clone, Debug)]
pub struct DefinitionDescriptor {
    pub identity: ComponentType,
    pub name: String,
    pub aliases: Vec<String>,
    pub version: u32,
}
pub struct SourceBindRequest {
    pub config: ValidatedConfig,
    pub schema: Arc<BoundSchema>,
    pub profile: SourceProfile,
    pub verified: Vec<Requirement>,
}
pub struct SinkBindRequest {
    pub config: ValidatedConfig,
    pub schema: Arc<BoundSchema>,
    pub profile: SinkProfile,
    pub verified: Vec<Requirement>,
}
pub struct DiscoveryRequest {
    pub config: ValidatedConfig,
    pub max_bytes: usize,
    pub max_fields: usize,
}
pub trait Discovery: Send {
    fn request_cancel(&mut self);
    /// Bounded setup I/O only; Pending registers a waker, cancellation is responsive.
    fn poll_result(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Arc<BoundSchema>, AttemptFailure>>;
}
/// A restored source must consume its selected participant's non-cloneable permit
/// before readiness. Fresh construction supplies neither state nor permit.
pub struct SourceInit {
    pub restoration: Option<RestorePermit>,
    pub owner: Owner,
    pub component: ComponentId,
    /// Exact immutable attempt binding, not `recovery_fingerprint()`.
    pub binding: Fingerprint,
    pub restore: Option<SourceRecovery>,
    pub limits: Limits,
}
/// Restore from the selected durable manifest under a fresh exclusive attempt.
/// Supply either the exact sealed material set (remain Prepared), or a completed
/// EpochRelease from authoritative recovery. Both paths also require the selected
/// participant's non-cloneable restoration permit. Consume it once, retain its
/// lease for pending recovery and revalidate current authority immediately before
/// reconciliation. Reconcile only this component's unpublished tail/format work
/// before Ready; never erase published obligations.
pub struct WriterInit {
    pub restoration: Option<RestorePermit>,
    pub owner: Owner,
    pub component: ComponentId,
    /// Exact immutable attempt binding. Captured state/permits use the separate
    /// connector-declared durable compatibility fingerprint.
    pub binding: Fingerprint,
    pub restore: Option<WriterRecovery>,
    pub pending: Vec<Committable>,
    pub resolved: Option<EpochRelease>,
    pub limits: Limits,
}
/// Committers reconstruct from committables, not a live writer or hidden local WAL.
pub struct CommitterInit {
    pub owner: Owner,
    pub component: ComponentId,
    /// Exact immutable attempt binding; historical materials retain their durable
    /// compatibility identity and fresh fenced authorizations.
    pub binding: Fingerprint,
}
/// Construction claims one actor per owner/component/role, including across
/// rebound factory handles. Recreating a closed/dropped actor needs a fresh
/// fenced attempt; repeated recovery does not authorize duplicate construction.
pub trait SourceFactory: Send + Sync {
    fn create(&self, init: SourceInit) -> Result<Box<dyn SourceReader>, Invalid>;
}
/// Writer and committer are distinct roles. Each has one construction claim per
/// owner/component/role, shared across rebound factories, not per factory handle.
pub trait SinkFactory: Send + Sync {
    fn create_writer(&self, init: WriterInit) -> Result<Box<dyn SinkWriter>, Invalid>;
    /// Commitment::None returns Unsupported. Bind must reject requests that need it.
    fn create_committer(&self, init: CommitterInit) -> Result<Box<dyn Committer>, Invalid>;
}
pub struct BoundSource {
    pub binding: SourceBinding,
    pub factory: Arc<dyn SourceFactory>,
}
pub struct BoundSink {
    pub binding: SinkBinding,
    pub factory: Arc<dyn SinkFactory>,
}
pub trait ConnectorDefinition: Send + Sync {
    fn descriptor(&self) -> &DefinitionDescriptor;
    fn config_schema(&self) -> &ConfigSchema;
    /// Deterministic, bounded complete combinations for this config and schema.
    /// No acquisition, client construction or external prerequisite assertion.
    fn source_profiles(
        &self,
        config: &ValidatedConfig,
        schema: &Arc<BoundSchema>,
    ) -> Result<OfferedProfiles<SourceProfile>, Invalid>;
    fn sink_profiles(
        &self,
        config: &ValidatedConfig,
        schema: &Arc<BoundSchema>,
    ) -> Result<OfferedProfiles<SinkProfile>, Invalid>;
    fn bind_selected_source(
        &self,
        config: ValidatedConfig,
        schema: Arc<BoundSchema>,
        selection: &OfferedProfile<SourceProfile>,
        verified: Vec<Requirement>,
    ) -> Result<BoundSource, Invalid> {
        self.source_profiles(&config, &schema)?.check(selection)?;
        self.bind_source(SourceBindRequest {
            config,
            schema,
            profile: selection.profile().clone(),
            verified,
        })
    }
    fn bind_selected_sink(
        &self,
        config: ValidatedConfig,
        schema: Arc<BoundSchema>,
        selection: &OfferedProfile<SinkProfile>,
        verified: Vec<Requirement>,
    ) -> Result<BoundSink, Invalid> {
        self.sink_profiles(&config, &schema)?.check(selection)?;
        self.bind_sink(SinkBindRequest {
            config,
            schema,
            profile: selection.profile().clone(),
            verified,
        })
    }
    fn start_discovery(&self, request: DiscoveryRequest) -> Result<Box<dyn Discovery>, Invalid>;
    /// Deterministic: no external acquisition/client creation or visible writes.
    fn bind_source(&self, request: SourceBindRequest) -> Result<BoundSource, Invalid>;
    fn bind_sink(&self, request: SinkBindRequest) -> Result<BoundSink, Invalid>;
}
/// Explicit connector-only registration; construction consumes the list and freezes it.
pub struct FrozenConnectors {
    definitions: Vec<Arc<dyn ConnectorDefinition>>,
    aliases: BTreeMap<String, usize>,
}
impl FrozenConnectors {
    pub fn new(definitions: Vec<Arc<dyn ConnectorDefinition>>) -> Result<Self, Invalid> {
        let mut aliases = BTreeMap::new();
        let mut ids = std::collections::BTreeSet::new();
        for (index, definition) in definitions.iter().enumerate() {
            let d = definition.descriptor();
            if d.version == 0 || !ids.insert(d.identity) {
                return Err(Invalid::Identity);
            }
            for name in std::iter::once(&d.name).chain(&d.aliases) {
                if name.is_empty() || aliases.insert(name.clone(), index).is_some() {
                    return Err(Invalid::Identity);
                }
            }
        }
        Ok(Self {
            definitions,
            aliases,
        })
    }
    pub fn resolve(&self, name: &str) -> Result<&Arc<dyn ConnectorDefinition>, Invalid> {
        self.aliases
            .get(name)
            .map(|i| &self.definitions[*i])
            .ok_or(Invalid::Identity)
    }
}

pub mod format {
    //! Transport codecs cannot acknowledge input, own offsets or commit output.
    use super::*;
    #[derive(Clone, Copy, Debug)]
    pub enum InputBoundary {
        Fragment,
        MessageEnd,
        StreamEnd,
    }
    #[derive(Clone, Copy, Debug)]
    pub struct FormatBudget {
        pub input_bytes: usize,
        pub retained_bytes: usize,
        pub output_rows: usize,
        pub output_bytes: usize,
    }
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum StepStatus {
        NeedInput,
        NeedOutput,
        Complete,
    }
    pub struct DecodeStep {
        pub consumed: usize,
        pub records: Vec<arrow_array::RecordBatch>,
        pub status: StepStatus,
    }
    #[derive(Clone, Debug)]
    pub struct FormatState {
        codec: CodecId,
        version: u32,
        binding: Fingerprint,
        bytes: Vec<u8>,
    }
    impl FormatState {
        pub fn new(
            codec: CodecId,
            version: u32,
            binding: Fingerprint,
            bytes: Vec<u8>,
            bound: usize,
        ) -> Result<Self, Invalid> {
            if version == 0 {
                return Err(Invalid::Version);
            }
            if bytes.len() > bound {
                return Err(Invalid::Bounds);
            }
            Ok(Self {
                codec,
                version,
                binding,
                bytes,
            })
        }
        pub fn validate(
            &self,
            codec: CodecId,
            version: u32,
            binding: Fingerprint,
            bound: usize,
        ) -> Result<&[u8], Invalid> {
            if self.codec != codec || self.version != version || self.binding != binding {
                return Err(Invalid::Identity);
            }
            if self.bytes.len() > bound {
                return Err(Invalid::Bounds);
            }
            Ok(&self.bytes)
        }
    }
    pub trait Decoder: Send {
        /// Check retained/input/output limits BEFORE append/allocation. Consumed
        /// bytes and complete records are explicit; one message is not one row.
        /// Failure after consuming bytes poisons the owning attempt.
        fn decode(
            &mut self,
            input: &[u8],
            boundary: InputBoundary,
            budget: FormatBudget,
        ) -> Result<DecodeStep, Invalid>;
        fn capture(&self) -> Result<FormatState, Invalid>;
    }
    pub struct EncodeStep {
        pub next_change: usize,
        pub bytes: Vec<u8>,
        pub status: StepStatus,
    }
    pub trait Encoder: Send {
        /// Never splits a coherent change without preserving its explicit cursor.
        fn encode(
            &mut self,
            input: &ChangeBatch,
            next_change: usize,
            budget: FormatBudget,
        ) -> Result<EncodeStep, Invalid>;
        fn capture(&self) -> Result<FormatState, Invalid>;
    }
    pub trait FormatFactory: Send + Sync {
        fn decoder(
            &self,
            schema: Arc<BoundSchema>,
            restored: Option<FormatState>,
            budget: FormatBudget,
        ) -> Result<Box<dyn Decoder>, Invalid>;
        fn encoder(
            &self,
            schema: Arc<BoundSchema>,
            restored: Option<FormatState>,
            budget: FormatBudget,
        ) -> Result<Box<dyn Encoder>, Invalid>;
    }
}
