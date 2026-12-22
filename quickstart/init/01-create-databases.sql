-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0

-- Runs once when the quickstart registry volume is first initialized.
-- POSTGRES_DB (the LakeIndex registry database, default lakeindex) is created by the
-- postgres image entrypoint; Polaris keeps its metadata in this separate database.
CREATE DATABASE polaris;
