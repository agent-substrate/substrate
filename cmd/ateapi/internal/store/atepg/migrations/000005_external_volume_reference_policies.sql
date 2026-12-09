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
-- volume deletes its policy and, through the tables below, its grants.
CREATE TABLE external_volume_reference_policies (
    atespace     text NOT NULL,
    volume_name  text NOT NULL,
    uid          text NOT NULL,
    version      bigint NOT NULL,
    proto        bytea NOT NULL,
    PRIMARY KEY (atespace, volume_name),
    CONSTRAINT external_volume_reference_policies_volume_fk
        FOREIGN KEY (atespace, volume_name)
        REFERENCES external_volumes(atespace, name) ON DELETE CASCADE
);

-- One row per atespace a policy lists in atespaces, keyed by the consumer
-- atespace, so finding what is shared with an atespace is one key range. That
-- range stays in one partition if tables are partitioned by atespace. Rows
-- match atespaces by name and have no foreign key to atespaces: deleting an
-- atespace leaves them, and the policy, unchanged.
CREATE TABLE external_volume_reference_grants (
    atespace         text NOT NULL,
    volume_atespace  text NOT NULL,
    volume_name      text NOT NULL,
    PRIMARY KEY (atespace, volume_atespace, volume_name),
    CONSTRAINT external_volume_reference_grants_policy_fk
        FOREIGN KEY (volume_atespace, volume_name)
        REFERENCES external_volume_reference_policies(atespace, volume_name) ON DELETE CASCADE
);

-- Serves the cascade when a policy is deleted. The table is keyed by
-- consumer, so with partitioning that cascade probes this index in every
-- partition.
CREATE INDEX external_volume_reference_grants_policy_idx
    ON external_volume_reference_grants (volume_atespace, volume_name);

-- One row per policy with all_atespaces set. It has no atespace column, so
-- partitioning by atespace leaves it whole.
CREATE TABLE external_volume_all_atespace_grants (
    volume_atespace  text NOT NULL,
    volume_name      text NOT NULL,
    PRIMARY KEY (volume_atespace, volume_name),
    CONSTRAINT external_volume_all_atespace_grants_policy_fk
        FOREIGN KEY (volume_atespace, volume_name)
        REFERENCES external_volume_reference_policies(atespace, volume_name) ON DELETE CASCADE
);
