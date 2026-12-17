-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party telemetry fixture: a string predicate on customer.
select count(*) as row_count
from customer
where c_mktsegment = 'BUILDING'
