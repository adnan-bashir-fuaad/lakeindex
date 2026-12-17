-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party telemetry fixture: BETWEEN on lineitem.
select count(*) as row_count
from lineitem
where l_shipdate between date '1994-01-01' and date '1994-01-31'
