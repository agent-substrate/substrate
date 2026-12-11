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

-- Track ActorTemplates that still need golden snapshot reconciliation so
-- ActorTemplateReconciler can query a small partial index instead of
-- full-scanning actor_templates on every resync tick. Pre-existing rows
-- default to TRUE and are lazily cleared on their first resync pass.
ALTER TABLE actor_templates
    ADD COLUMN golden_snapshot_pending boolean NOT NULL DEFAULT TRUE;

CREATE INDEX actor_templates_golden_pending_idx
    ON actor_templates (atespace, name)
    WHERE golden_snapshot_pending;
