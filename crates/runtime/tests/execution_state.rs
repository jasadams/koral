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
// Modified for Koral from flink-runtime execution/ExecutionState.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use koral_runtime::jobgraph::ExecutionState;

#[test]
fn execution_states_display_their_upstream_names() {
    let states = [
        (ExecutionState::Created, "CREATED"),
        (ExecutionState::Scheduled, "SCHEDULED"),
        (ExecutionState::Deploying, "DEPLOYING"),
        (ExecutionState::Running, "RUNNING"),
        (ExecutionState::Finished, "FINISHED"),
        (ExecutionState::Canceling, "CANCELING"),
        (ExecutionState::Canceled, "CANCELED"),
        (ExecutionState::Failed, "FAILED"),
        (ExecutionState::Reconciling, "RECONCILING"),
        (ExecutionState::Initializing, "INITIALIZING"),
    ];
    for (state, name) in states {
        assert_eq!(state.to_string(), name);
    }
}
