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
// Modified for Koral from source/KafkaSource.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

use super::builder::KafkaSourceBuilder;
use crate::enumerator::initializer::OffsetsInitializer;
use crate::enumerator::subscriber::KafkaSubscriber;
use crate::enumerator::{
    KafkaSourceEnumState, KafkaSourceEnumStateSerializer, KafkaSourceEnumerator,
};
use crate::reader::{KafkaRecordDeserializationSchema, KafkaRecordEmitter, KafkaSourceReader};
use crate::split::{KafkaPartitionSplit, KafkaPartitionSplitSerializer};
use crate::types::Properties;
use koral_connector_api::config::Configuration;
use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_api::source::{
    Boundedness, Source, SourceError, SourceReader, SourceReaderContext, SplitEnumerator,
    SplitEnumeratorContext,
};
use std::rc::Rc;
use std::sync::Arc;
use tokio::runtime::Handle;

/// `SerializableSupplier<String>`: where the client's rack id comes from.
pub type RackIdSupplier = Arc<dyn Fn() -> String + Send + Sync>;

/// Flink `KafkaSource`: the Kafka source, built with [`KafkaSourceBuilder`].
pub struct KafkaSource<OUT> {
    // Users can choose only one of the following ways to specify the topics to consume from.
    pub(super) subscriber: Arc<dyn KafkaSubscriber>,
    // Users can specify the starting / stopping offset initializer.
    pub(super) starting_offsets_initializer: Arc<dyn OffsetsInitializer>,
    pub(super) stopping_offsets_initializer: Arc<dyn OffsetsInitializer>,
    // Boundedness
    pub(super) boundedness: Boundedness,
    pub(super) deserialization_schema: Arc<dyn KafkaRecordDeserializationSchema<OUT>>,
    // The configurations.
    pub(super) props: Properties,
    // Client rackId callback
    pub(super) rack_id_supplier: Option<RackIdSupplier>,
    pub(super) runtime_handle: Option<Handle>,
}

impl<OUT: Send + 'static> KafkaSource<OUT> {
    /// `KafkaSource.builder()`.
    pub fn builder() -> KafkaSourceBuilder<OUT> {
        KafkaSourceBuilder::new()
    }

    /// Supplies the Tokio runtime the reader's fetcher tasks run on; without it the reader uses
    /// the runtime of the thread that creates it.
    pub fn with_runtime_handle(mut self, handle: Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    /// `createReader(readerContext, splitFinishedHook)` (`@VisibleForTesting`).
    pub fn create_reader_with_hook(
        &self,
        reader_context: Rc<dyn SourceReaderContext>,
        split_finished_hook: impl Fn(&[String]) + Send + Sync + 'static,
    ) -> Result<KafkaSourceReader<OUT>, SourceError> {
        let handle = match &self.runtime_handle {
            Some(handle) => handle.clone(),
            None => Handle::try_current().map_err(|_| {
                SourceError::from("no Tokio runtime: supply one with with_runtime_handle")
            })?,
        };
        self.deserialization_schema.open()?;
        let record_emitter = KafkaRecordEmitter::new(Arc::clone(&self.deserialization_schema));
        Ok(KafkaSourceReader::new(
            handle,
            self.props.clone(),
            record_emitter,
            &self.get_configuration(),
            reader_context,
            self.rack_id_supplier.clone(),
            split_finished_hook,
        )?)
    }

    /// `getConfiguration` (`@VisibleForTesting`): the properties as a `Configuration`.
    pub fn get_configuration(&self) -> Configuration {
        let mut config = Configuration::new();
        for key in self.props.string_property_names() {
            config.set_string(key, self.props.get_property(key).unwrap_or_default());
        }
        config
    }

    /// `getKafkaSubscriber` (`@VisibleForTesting`).
    pub fn get_kafka_subscriber(&self) -> &Arc<dyn KafkaSubscriber> {
        &self.subscriber
    }

    /// `getStoppingOffsetsInitializer` (`@VisibleForTesting`).
    pub fn get_stopping_offsets_initializer(&self) -> &Arc<dyn OffsetsInitializer> {
        &self.stopping_offsets_initializer
    }

    /// The properties the consumers and the admin client are created from.
    pub fn properties(&self) -> &Properties {
        &self.props
    }
}

impl<OUT: Send + 'static> Source for KafkaSource<OUT> {
    type Record = OUT;
    type Split = KafkaPartitionSplit;
    type EnumCheckpoint = KafkaSourceEnumState;

    fn boundedness(&self) -> Boundedness {
        self.boundedness
    }

    fn create_enumerator(
        &self,
        enum_context: Arc<dyn SplitEnumeratorContext<KafkaPartitionSplit>>,
    ) -> Result<Box<dyn SplitEnumerator<KafkaPartitionSplit, KafkaSourceEnumState>>, SourceError>
    {
        Ok(Box::new(KafkaSourceEnumerator::new(
            Arc::clone(&self.subscriber),
            Arc::clone(&self.starting_offsets_initializer),
            Arc::clone(&self.stopping_offsets_initializer),
            self.props.clone(),
            enum_context,
            self.boundedness,
        )?))
    }

    fn restore_enumerator(
        &self,
        enum_context: Arc<dyn SplitEnumeratorContext<KafkaPartitionSplit>>,
        checkpoint: KafkaSourceEnumState,
    ) -> Result<Box<dyn SplitEnumerator<KafkaPartitionSplit, KafkaSourceEnumState>>, SourceError>
    {
        Ok(Box::new(KafkaSourceEnumerator::with_state(
            Arc::clone(&self.subscriber),
            Arc::clone(&self.starting_offsets_initializer),
            Arc::clone(&self.stopping_offsets_initializer),
            self.props.clone(),
            enum_context,
            self.boundedness,
            &checkpoint,
            None,
        )?))
    }

    fn create_reader(
        &self,
        reader_context: Rc<dyn SourceReaderContext>,
    ) -> Result<Box<dyn SourceReader<OUT, KafkaPartitionSplit>>, SourceError> {
        Ok(Box::new(
            self.create_reader_with_hook(reader_context, |_| {})?,
        ))
    }

    fn split_serializer(
        &self,
    ) -> Arc<dyn SimpleVersionedSerializer<KafkaPartitionSplit> + Send + Sync> {
        Arc::new(KafkaPartitionSplitSerializer)
    }

    fn enumerator_checkpoint_serializer(
        &self,
    ) -> Arc<dyn SimpleVersionedSerializer<KafkaSourceEnumState> + Send + Sync> {
        Arc::new(KafkaSourceEnumStateSerializer)
    }
}
