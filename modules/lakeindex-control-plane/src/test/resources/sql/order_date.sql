-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party telemetry fixture: a date predicate on orders.
select
    o_orderpriority,
    count(*) as row_count
from orders
where o_orderdate < date '1995-01-01'
group by o_orderpriority
