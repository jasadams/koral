//! Connector definitions, the frozen binding registry and the resolved source and sink
//! nodes.

use crate::error::PlanError;
use crate::schema::SchemaMapping;
use koral_connector_api::config::{GlobalConfiguration, ReadableConfig};
use koral_table_factory::connector::sink::DynamicTableSink;
use koral_table_factory::connector::source::DynamicTableSource;
use koral_table_factory::factories::{DynamicTableSinkFactory, DynamicTableSourceFactory};
use koral_table_factory::factory_util::{
    CONNECTOR, create_dynamic_table_sink, create_dynamic_table_source, discover_factory,
};
use koral_table_factory::{
    ChangelogMode, DataType, FactoryRegistry, ObjectIdentifier, ResolvedCatalogTable,
};
use koral_types::BoundSchema;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// Which side of a job a connector serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConnectorRole {
    Source,
    Sink,
}

impl fmt::Display for ConnectorRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Source => "source",
            Self::Sink => "sink",
        })
    }
}

/// What a version number in a [`BindingIdentity`] versions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionKind {
    /// The connector implementation.
    Component,
    /// The declared capabilities, such as the change modes.
    Capability,
    /// The layout of the connector's persisted state.
    Layout,
    /// The table configuration, as a [`ConfigurationFingerprint`].
    Configuration,
    /// The table schema and its mapping, as a [`SchemaFingerprint`].
    Schema,
}

impl fmt::Display for VersionKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Component => "component version",
            Self::Capability => "capability version",
            Self::Layout => "layout version",
            Self::Configuration => "configuration fingerprint",
            Self::Schema => "schema fingerprint",
        })
    }
}

/// The versions a connector declares. A change to what the connector accepts or
/// produces raises `capability`; a change to its persisted state raises `layout`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ConnectorVersions {
    pub component: u32,
    pub capability: u32,
    pub layout: u32,
}

/// A stable digest of the non-sensitive table options (FNV-1a over length-prefixed keys
/// and values in key order). Options whose key is sensitive, by Flink's key list or the
/// configuration's additional sensitive keys, are left out, so a rotated secret does not
/// change the identity and the digest reveals nothing of a secret. The key list matches
/// by substring, so an option such as `scan.token-bucket.size` is left out too and a
/// change to it is not detected. Defaults are not applied: an explicit default value
/// changes the digest. It detects a changed configuration; it is not a security hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ConfigurationFingerprint(pub u64);

impl ConfigurationFingerprint {
    pub fn of(options: &BTreeMap<String, String>, additional_sensitive_keys: &[String]) -> Self {
        let mut hash = FNV_OFFSET;
        let mut feed = |bytes: &[u8]| fnv(&mut hash, bytes);
        for (key, value) in options {
            if GlobalConfiguration::is_sensitive(key, additional_sensitive_keys) {
                continue;
            }
            feed(key.as_bytes());
            feed(value.as_bytes());
        }
        Self(hash)
    }
}

/// A stable digest of a table's schema and schema mapping: for every column its field
/// id, name, nullability and Arrow type, then the external field it maps to. It changes
/// when a column is added, removed, reordered, retyped or remapped. The type is hashed
/// through its `Debug` text, which is fixed by the pinned Arrow version.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SchemaFingerprint(pub u64);

impl SchemaFingerprint {
    pub fn of(schema: &BoundSchema, mapping: &SchemaMapping) -> Self {
        let mut hash = FNV_OFFSET;
        let mut feed = |bytes: &[u8]| fnv(&mut hash, bytes);
        for ((field, id), mapped) in schema
            .arrow()
            .fields()
            .iter()
            .zip(schema.fields())
            .zip(mapping.columns())
        {
            feed(&id.0.to_le_bytes());
            feed(field.name().as_bytes());
            feed(&[u8::from(field.is_nullable())]);
            feed(format!("{:?}", field.data_type()).as_bytes());
            feed(mapped.external.as_bytes());
        }
        Self(hash)
    }
}

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// FNV-1a over the length (8 bytes, little endian) and the bytes.
fn fnv(hash: &mut u64, bytes: &[u8]) {
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    for byte in (bytes.len() as u64).to_le_bytes().iter().chain(bytes) {
        *hash ^= u64::from(*byte);
        *hash = hash.wrapping_mul(PRIME);
    }
}

/// What a plan records about a bound connector, and what restore compares.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BindingIdentity {
    pub component: String,
    pub role: ConnectorRole,
    pub versions: ConnectorVersions,
    pub configuration: ConfigurationFingerprint,
    pub schema: SchemaFingerprint,
}

/// A connector as the composition root declares it: the factory identifier, the
/// versions, and for each role it serves the change mode it produces or accepts.
#[derive(Clone, Debug)]
pub struct ConnectorDefinition {
    identifier: String,
    versions: ConnectorVersions,
    source_mode: Option<ChangelogMode>,
    sink_mode: Option<ChangelogMode>,
}

impl ConnectorDefinition {
    /// A connector that serves as a source producing `mode`.
    pub fn source(
        identifier: impl Into<String>,
        versions: ConnectorVersions,
        mode: ChangelogMode,
    ) -> Self {
        Self {
            identifier: identifier.into(),
            versions,
            source_mode: Some(mode),
            sink_mode: None,
        }
    }

    /// A connector that serves as a sink accepting `mode`.
    pub fn sink(
        identifier: impl Into<String>,
        versions: ConnectorVersions,
        mode: ChangelogMode,
    ) -> Self {
        Self {
            identifier: identifier.into(),
            versions,
            source_mode: None,
            sink_mode: Some(mode),
        }
    }

    /// Also serves as a source producing `mode`.
    pub fn with_source(mut self, mode: ChangelogMode) -> Self {
        self.source_mode = Some(mode);
        self
    }

    /// Also serves as a sink accepting `mode`.
    pub fn with_sink(mut self, mode: ChangelogMode) -> Self {
        self.sink_mode = Some(mode);
        self
    }

    pub fn identifier(&self) -> &str {
        &self.identifier
    }

    pub fn versions(&self) -> ConnectorVersions {
        self.versions
    }

    pub fn source_mode(&self) -> Option<&ChangelogMode> {
        self.source_mode.as_ref()
    }

    pub fn sink_mode(&self) -> Option<&ChangelogMode> {
        self.sink_mode.as_ref()
    }
}

/// Collects definitions; a second definition of one identifier is refused at once.
#[derive(Default)]
pub struct BindingRegistryBuilder {
    definitions: BTreeMap<String, ConnectorDefinition>,
}

impl BindingRegistryBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn define(&mut self, definition: ConnectorDefinition) -> Result<&mut Self, PlanError> {
        if definition.identifier.is_empty() {
            return Err(PlanError::EmptyIdentifier);
        }
        if self.definitions.contains_key(&definition.identifier) {
            return Err(PlanError::DuplicateDefinition {
                identifier: definition.identifier,
            });
        }
        self.definitions
            .insert(definition.identifier.clone(), definition);
        Ok(self)
    }

    /// Checks every definition against the factory registry and freezes both. Each role
    /// a definition declares needs exactly one factory with that identifier, found as the
    /// table factory model finds it.
    pub fn freeze(
        self,
        factories: Arc<FactoryRegistry>,
        configuration: Arc<dyn ReadableConfig + Send + Sync>,
    ) -> Result<BindingRegistry, PlanError> {
        for definition in self.definitions.values() {
            let id = definition.identifier.as_str();
            if definition.source_mode.is_some() {
                discover_factory::<dyn DynamicTableSourceFactory>(&factories, id).map_err(
                    |cause| PlanError::Factory {
                        identifier: id.to_owned(),
                        role: ConnectorRole::Source,
                        cause,
                    },
                )?;
            }
            if definition.sink_mode.is_some() {
                discover_factory::<dyn DynamicTableSinkFactory>(&factories, id).map_err(
                    |cause| PlanError::Factory {
                        identifier: id.to_owned(),
                        role: ConnectorRole::Sink,
                        cause,
                    },
                )?;
            }
        }
        let sensitive_keys = configuration
            .additional_sensitive_keys()
            .map_err(|cause| PlanError::Configuration(cause.to_string()))?;
        Ok(BindingRegistry {
            definitions: self.definitions,
            factories,
            configuration,
            sensitive_keys,
        })
    }
}

/// A table as the SQL front end hands it over: its identifier, schema, options and the
/// mapping of its columns to external fields. `expected` is set when a plan is restored,
/// and then the binding must still have the identity the plan was made with.
#[derive(Clone)]
pub struct TableDeclaration {
    identifier: ObjectIdentifier,
    schema: DataType,
    options: BTreeMap<String, String>,
    mapping: SchemaMapping,
    expected: Option<BindingIdentity>,
}

impl TableDeclaration {
    /// A table whose columns map to external fields of the same name.
    pub fn new(
        identifier: ObjectIdentifier,
        schema: DataType,
        options: BTreeMap<String, String>,
    ) -> Result<Self, PlanError> {
        let mapping = SchemaMapping::by_name(&schema)?;
        Ok(Self {
            identifier,
            schema,
            options,
            mapping,
            expected: None,
        })
    }

    /// Replaces the mapping; it must be a mapping of this table's schema.
    pub fn with_mapping(mut self, mapping: SchemaMapping) -> Result<Self, PlanError> {
        if !mapping.fits(&self.schema) {
            return Err(PlanError::SchemaMismatch(
                "the mapping is not a mapping of the table schema".into(),
            ));
        }
        self.mapping = mapping;
        Ok(self)
    }

    /// Requires the resolved binding to have exactly this identity.
    pub fn expecting(mut self, identity: BindingIdentity) -> Self {
        self.expected = Some(identity);
        self
    }

    pub fn identifier(&self) -> &ObjectIdentifier {
        &self.identifier
    }

    pub fn schema(&self) -> &DataType {
        &self.schema
    }

    pub fn options(&self) -> &BTreeMap<String, String> {
        &self.options
    }

    pub fn mapping(&self) -> &SchemaMapping {
        &self.mapping
    }
}

impl fmt::Debug for TableDeclaration {
    /// Option values under a key that Flink's list marks sensitive are not printed. The
    /// configuration's additional sensitive keys are not known here.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let options: BTreeMap<&String, &str> = self
            .options
            .iter()
            .map(|(key, value)| {
                let shown = if GlobalConfiguration::is_sensitive(key, &[]) {
                    GlobalConfiguration::HIDDEN_CONTENT
                } else {
                    value.as_str()
                };
                (key, shown)
            })
            .collect();
        f.debug_struct("TableDeclaration")
            .field("identifier", &self.identifier)
            .field("schema", &self.schema)
            .field("options", &options)
            .field("mapping", &self.mapping)
            .field("expected", &self.expected)
            .finish()
    }
}

/// The frozen set of connector definitions and the factories they were checked against.
pub struct BindingRegistry {
    definitions: BTreeMap<String, ConnectorDefinition>,
    factories: Arc<FactoryRegistry>,
    configuration: Arc<dyn ReadableConfig + Send + Sync>,
    sensitive_keys: Vec<String>,
}

impl BindingRegistry {
    /// The definition of a connector, if there is one.
    pub fn definition(&self, identifier: &str) -> Option<&ConnectorDefinition> {
        self.definitions.get(identifier)
    }

    /// Resolves a source table (as a temporary table, which only the factory context
    /// records): finds the definition, creates the source with the table
    /// factory, and checks the identity and the declared change mode.
    pub fn resolve_source(&self, table: &TableDeclaration) -> Result<SourceNode, PlanError> {
        let definition = self.definition_of(table)?;
        let declared = definition
            .source_mode
            .clone()
            .ok_or_else(|| role_missing(definition, ConnectorRole::Source))?;
        let identity = self.identity(definition, ConnectorRole::Source, table)?;
        let source = create_dynamic_table_source(
            None,
            table.identifier.clone(),
            self.catalog_table(table),
            self.configuration.clone(),
            self.factories.clone(),
            true,
        )
        .map_err(|cause| factory_error(definition, ConnectorRole::Source, cause))?;
        let actual = source
            .as_scan_table_source()
            .ok_or_else(|| PlanError::NotScanSource {
                identifier: definition.identifier.clone(),
            })?
            .changelog_mode();
        if actual != declared {
            return Err(capability_mismatch(
                definition,
                ConnectorRole::Source,
                &declared,
                &actual,
            ));
        }
        Ok(SourceNode {
            identity,
            schema: table.schema.clone(),
            mapping: table.mapping.clone(),
            changelog_mode: actual,
            source: Arc::from(source),
        })
    }

    /// Resolves a sink table; see [`resolve_source`](Self::resolve_source). The sink must
    /// accept its declared mode when asked for it.
    pub fn resolve_sink(&self, table: &TableDeclaration) -> Result<SinkNode, PlanError> {
        let definition = self.definition_of(table)?;
        let declared = definition
            .sink_mode
            .clone()
            .ok_or_else(|| role_missing(definition, ConnectorRole::Sink))?;
        let identity = self.identity(definition, ConnectorRole::Sink, table)?;
        let sink = create_dynamic_table_sink(
            None,
            table.identifier.clone(),
            self.catalog_table(table),
            self.configuration.clone(),
            self.factories.clone(),
            true,
        )
        .map_err(|cause| factory_error(definition, ConnectorRole::Sink, cause))?;
        let actual = sink.changelog_mode(&declared);
        if actual != declared {
            return Err(capability_mismatch(
                definition,
                ConnectorRole::Sink,
                &declared,
                &actual,
            ));
        }
        Ok(SinkNode {
            identity,
            schema: table.schema.clone(),
            mapping: table.mapping.clone(),
            accepted_mode: declared,
            sink: Arc::from(sink),
        })
    }

    fn catalog_table(&self, table: &TableDeclaration) -> ResolvedCatalogTable {
        ResolvedCatalogTable::new(table.schema.clone(), table.options.clone())
    }

    fn definition_of(&self, table: &TableDeclaration) -> Result<&ConnectorDefinition, PlanError> {
        let connector = table
            .options
            .get(CONNECTOR.key())
            .ok_or(PlanError::MissingConnectorOption)?;
        self.definitions
            .get(connector)
            .ok_or_else(|| PlanError::UnknownBinding {
                identifier: connector.clone(),
            })
    }

    fn identity(
        &self,
        definition: &ConnectorDefinition,
        role: ConnectorRole,
        table: &TableDeclaration,
    ) -> Result<BindingIdentity, PlanError> {
        let identity = BindingIdentity {
            component: definition.identifier.clone(),
            role,
            versions: definition.versions,
            configuration: ConfigurationFingerprint::of(&table.options, &self.sensitive_keys),
            schema: SchemaFingerprint::of(&table.schema, &table.mapping),
        };
        if let Some(expected) = &table.expected {
            check_identity(expected, &identity)?;
        }
        Ok(identity)
    }
}

fn check_identity(expected: &BindingIdentity, actual: &BindingIdentity) -> Result<(), PlanError> {
    if expected.component != actual.component || expected.role != actual.role {
        return Err(PlanError::IdentityMismatch {
            identifier: actual.component.clone(),
        });
    }
    let checks = [
        (
            VersionKind::Component,
            u64::from(expected.versions.component),
            u64::from(actual.versions.component),
        ),
        (
            VersionKind::Capability,
            u64::from(expected.versions.capability),
            u64::from(actual.versions.capability),
        ),
        (
            VersionKind::Layout,
            u64::from(expected.versions.layout),
            u64::from(actual.versions.layout),
        ),
        (
            VersionKind::Configuration,
            expected.configuration.0,
            actual.configuration.0,
        ),
        (VersionKind::Schema, expected.schema.0, actual.schema.0),
    ];
    for (kind, expected, actual_value) in checks {
        if expected != actual_value {
            return Err(PlanError::VersionMismatch {
                identifier: actual.component.clone(),
                kind,
                expected,
                actual: actual_value,
            });
        }
    }
    Ok(())
}

fn role_missing(definition: &ConnectorDefinition, role: ConnectorRole) -> PlanError {
    PlanError::RoleNotDefined {
        identifier: definition.identifier.clone(),
        role,
    }
}

fn factory_error(
    definition: &ConnectorDefinition,
    role: ConnectorRole,
    cause: koral_table_factory::ValidationException,
) -> PlanError {
    PlanError::Factory {
        identifier: definition.identifier.clone(),
        role,
        cause,
    }
}

fn capability_mismatch(
    definition: &ConnectorDefinition,
    role: ConnectorRole,
    declared: &ChangelogMode,
    actual: &ChangelogMode,
) -> PlanError {
    PlanError::CapabilityMismatch {
        identifier: definition.identifier.clone(),
        role,
        declared: declared.to_string(),
        actual: actual.to_string(),
    }
}

/// A resolved source: the schema it produces, the mapping to its external fields, the
/// change mode it produces and the source declaration the table factory created.
#[derive(Clone)]
pub struct SourceNode {
    identity: BindingIdentity,
    schema: DataType,
    mapping: SchemaMapping,
    changelog_mode: ChangelogMode,
    source: Arc<dyn DynamicTableSource>,
}

impl SourceNode {
    pub fn binding(&self) -> &BindingIdentity {
        &self.identity
    }

    pub fn schema(&self) -> &DataType {
        &self.schema
    }

    pub fn mapping(&self) -> &SchemaMapping {
        &self.mapping
    }

    pub fn changelog_mode(&self) -> &ChangelogMode {
        &self.changelog_mode
    }

    pub fn source(&self) -> &Arc<dyn DynamicTableSource> {
        &self.source
    }
}

impl fmt::Debug for SourceNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourceNode")
            .field("binding", &self.identity)
            .field("changelog_mode", &self.changelog_mode)
            .field("source", &self.source.as_summary_string())
            .finish_non_exhaustive()
    }
}

/// A resolved sink: the schema it writes, the mapping to its external fields, the
/// change mode it accepts and the sink declaration the table factory created.
#[derive(Clone)]
pub struct SinkNode {
    identity: BindingIdentity,
    schema: DataType,
    mapping: SchemaMapping,
    accepted_mode: ChangelogMode,
    sink: Arc<dyn DynamicTableSink>,
}

impl SinkNode {
    pub fn binding(&self) -> &BindingIdentity {
        &self.identity
    }

    pub fn schema(&self) -> &DataType {
        &self.schema
    }

    pub fn mapping(&self) -> &SchemaMapping {
        &self.mapping
    }

    /// The mode the definition declares and the sink confirmed at resolution.
    pub fn accepted_mode(&self) -> &ChangelogMode {
        &self.accepted_mode
    }

    pub fn sink(&self) -> &Arc<dyn DynamicTableSink> {
        &self.sink
    }
}

impl fmt::Debug for SinkNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SinkNode")
            .field("binding", &self.identity)
            .field("accepted_mode", &self.accepted_mode)
            .field("sink", &self.sink.as_summary_string())
            .finish_non_exhaustive()
    }
}
