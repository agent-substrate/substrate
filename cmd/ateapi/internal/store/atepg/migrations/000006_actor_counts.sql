-- Copyright 2026 The Agent Substrate Authors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- +goose Up

-- Actor counts that cannot be read from a fleet sized table: the total and
-- the states an actor is rarely in, per template. The statement that writes
-- an actor also updates one of its template's rows, so the counts commit or
-- roll back with the actor. RESUMING, RUNNING and SUSPENDING are counted from
-- worker_assignments, so the suspend and resume path never writes here. Rows
-- are created on first use; only their sum per template means anything.
CREATE TABLE actor_counts (
    template_atespace text     NOT NULL,
    template_name     text     NOT NULL,
    shard             smallint NOT NULL,
    total             bigint   NOT NULL,
    crashed           bigint   NOT NULL,
    deleting          bigint   NOT NULL,
    reverting         bigint   NOT NULL,
    PRIMARY KEY (template_atespace, template_name, shard)
);

-- The first count reads every actor once, in key order, and keeps the last
-- key it counted here. Writes move actor_counts only for actors behind it.
CREATE TABLE actor_count_sweep (
    id              boolean PRIMARY KEY DEFAULT true CHECK (id),
    done            boolean NOT NULL DEFAULT false,
    counted         bigint  NOT NULL DEFAULT 0,
    cursor_atespace text,
    cursor_name     text
);
INSERT INTO actor_count_sweep DEFAULT VALUES;
