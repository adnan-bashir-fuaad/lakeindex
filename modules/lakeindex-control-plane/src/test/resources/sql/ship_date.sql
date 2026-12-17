-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party telemetry fixture: a date predicate on lineitem.
select
    l_returnflag,
    l_linestatus,
    count(*) as row_count
from lineitem
where l_shipdate >= date '1997-01-01'
group by l_returnflag, l_linestatus
