-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0

-- Applied once by the postgres entrypoint after 01-create-databases.sql.
-- Switches to the Polaris metadata database and loads the pinned Polaris 1.9.1
-- relational-jdbc PostgreSQL schema (postgres/schema.sql from the apache/polaris
-- image) verbatim from polaris-schema.inc, which is not auto-executed by name.
\connect polaris
\i /docker-entrypoint-initdb.d/polaris-schema.inc
