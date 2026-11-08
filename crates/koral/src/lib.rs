//! The Koral composition root: reads a SQL script, binds it through `koral-sql` into the
//! `koral-plan` graph, constructs the source and sink the plan names through the frozen
//! connector registrations, and runs the job in this process at parallelism one.
//!
//! See the [README](https://github.com/jasadams/koral/blob/main/crates/koral/README.md) for
//! the job directory, the checkpoint protocol and what is not covered.

#![forbid(unsafe_code)]

mod adapt;
mod block;
pub mod cli;
mod engine;
mod error;
mod job_dir;
mod runner;
mod sink_stage;
mod source_stage;
mod task;
mod time;

pub use engine::{Engine, EngineBuilder, SourceBuilder};
pub use error::{OwnershipError, RunError};
pub use job_dir::{JobDirectory, JobIdentity};
pub use runner::{JobConfig, JobReport, Outcome, StopHandle, plan_fingerprint, run};
pub use source_stage::{SourceStage, SourceStep, StageContext, TypedSourceStage};
pub use time::{LoopExecutor, LoopProcessingTime, LoopTimer};

/// The connectors this build links: Kafka, with the CSV record format, which is insert-only.
///
/// The Kafka table factory is both a source and a sink factory; the format is found through the
/// registry as a decoder and an encoder of rows, so the connector names no concrete format. The
/// source runtime recovers the concrete `KafkaSource<ChangeBatch>` from the created table
/// source. The declared change modes are those of the only format linked, CSV, which carries no
/// row kinds: the plan refuses a table whose actual mode differs from its declaration, so a
/// format that carried updates or deletes would have to be registered with its own modes.
pub fn builtin_engine() -> Engine {
    use koral_connector_kafka::source::KafkaSource;
    use koral_connector_kafka::table::KafkaDynamicTableFactory;
    use koral_format_csv::CsvRowFormatFactory;
    use koral_plan::{ConnectorDefinition, ConnectorVersions};
    use koral_table_factory::changelog::ChangelogMode;
    use koral_table_factory::connector::format::{RowDeserializer, RowSerializer};
    use koral_types::ChangeBatch;
    use std::sync::Arc;

    const VERSIONS: ConnectorVersions = ConnectorVersions {
        component: 1,
        capability: 1,
        layout: 1,
    };
    // The Kafka readers run on this runtime; the engine keeps it, enters it for a job and drops it last.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .thread_name("koral-kafka")
        .build()
        .expect("the connector runtime starts");
    let mut builder = EngineBuilder::new();
    let kafka =
        Arc::new(KafkaDynamicTableFactory::new().with_runtime_handle(runtime.handle().clone()));
    builder.runtime(runtime);

    builder
        .factories()
        .register_source_factory(Arc::clone(&kafka));
    builder.factories().register_sink_factory(kafka);
    let csv = Arc::new(CsvRowFormatFactory);
    builder
        .factories()
        .register_decoding_format_factory::<RowDeserializer, _>(Arc::clone(&csv));
    builder
        .factories()
        .register_encoding_format_factory::<RowSerializer, _>(csv);
    builder
        .define(
            ConnectorDefinition::source("kafka", VERSIONS, ChangelogMode::insert_only())
                .with_sink(ChangelogMode::insert_only()),
        )
        .expect("the kafka definition is unique");
    builder.source_runtime::<KafkaSource<ChangeBatch>>("kafka");
    builder
        .freeze()
        .expect("the built-in registrations are consistent")
}
