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

-- One row per Actor, holding its metadata and status. Kept apart from actors
-- so that a status change does not rewrite the fields clients write. uid and
-- version are the Actor's: every Actor write updates this row.
CREATE TABLE actor_statuses (
    atespace    text NOT NULL,
    actor_name  text NOT NULL,
    uid         text NOT NULL,
    version     bigint NOT NULL,
    proto       bytea NOT NULL,
    PRIMARY KEY (atespace, actor_name),
    FOREIGN KEY (atespace, actor_name)
        REFERENCES actors(atespace, name) ON DELETE CASCADE
);
