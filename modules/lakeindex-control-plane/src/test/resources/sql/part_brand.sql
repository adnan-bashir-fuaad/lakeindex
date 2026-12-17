-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party telemetry fixture: a string predicate on part.
select count(*) as row_count
from part
where p_brand = 'Brand#12'
