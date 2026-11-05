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
// Modified for Koral from flink-runtime checkpoint/CheckpointSubsumeHelper.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's completed-checkpoint subsumption rule.

use crate::checkpoint::completed::CompletedCheckpoint;
use koral_connector_api::SourceError;
use std::collections::VecDeque;
use std::sync::Arc;

/// Removes completed checkpoints until at most `num_retain` remain.
///
/// The latest checkpoint is never removed. Older savepoints are removable; the
/// latest non-savepoint is kept unless the latest checkpoint is a synchronous
/// savepoint (savepoint execution is deferred, so that branch is unreachable
/// today but retained for fidelity). Returns the subsumed checkpoint with the
/// largest id, as upstream does.
pub fn subsume<F>(
    checkpoints: &mut VecDeque<Arc<CompletedCheckpoint>>,
    num_retain: usize,
    mut subsume_action: F,
) -> Option<Arc<CompletedCheckpoint>>
where
    F: FnMut(&Arc<CompletedCheckpoint>) -> Result<(), SourceError>,
{
    if checkpoints.is_empty() || checkpoints.len() <= num_retain {
        return None;
    }
    let latest = Arc::clone(checkpoints.back().expect("the deque is non-empty"));
    let latest_not_savepoint = checkpoints
        .iter()
        .rev()
        .find(|checkpoint| !checkpoint.properties().is_savepoint())
        .cloned();
    let mut last_subsumed: Option<Arc<CompletedCheckpoint>> = None;
    let mut index = 0;
    while checkpoints.len() > num_retain && index < checkpoints.len() {
        let next = Arc::clone(&checkpoints[index]);
        if can_subsume(&next, &latest, latest_not_savepoint.as_ref()) {
            if last_subsumed
                .as_ref()
                .is_none_or(|current| next.checkpoint_id() > current.checkpoint_id())
            {
                last_subsumed = Some(Arc::clone(&next));
            }
            checkpoints.remove(index);
            // Upstream logs and continues when a subsume action fails; the
            // checkpoint stays removed either way.
            let _ = subsume_action(&next);
        } else {
            index += 1;
        }
    }
    last_subsumed
}

fn can_subsume(
    next: &Arc<CompletedCheckpoint>,
    latest: &Arc<CompletedCheckpoint>,
    latest_not_savepoint: Option<&Arc<CompletedCheckpoint>>,
) -> bool {
    if Arc::ptr_eq(next, latest) {
        false
    } else if next.properties().is_savepoint() || latest.properties().is_synchronous() {
        true
    } else {
        latest_not_savepoint.is_some_and(|checkpoint| !Arc::ptr_eq(checkpoint, next))
    }
}
