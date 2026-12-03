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

-- An ExternalVolume's reference policy, keyed by the volume. Deleting the
-- volume deletes its policy. atespaces and all_atespaces copy the proto's
-- fields of the same names, so later migrations can index them in SQL.
CREATE TABLE external_volume_reference_policies (
    atespace       text NOT NULL,
    volume_name    text NOT NULL,
    uid            text NOT NULL,
    version        bigint NOT NULL,
    proto          bytea NOT NULL,
    atespaces      text[] NOT NULL,
    all_atespaces  boolean NOT NULL,
    PRIMARY KEY (atespace, volume_name),
    CHECK (NOT (all_atespaces AND cardinality(atespaces) > 0)),
    CONSTRAINT external_volume_reference_policies_volume_fk
        FOREIGN KEY (atespace, volume_name)
        REFERENCES external_volumes(atespace, name) ON DELETE CASCADE
);
