-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party parser fixture: date range, grouping and aggregate inputs.
select
    region,
    category,
    sum(quantity) as total_quantity,
    avg(price) as avg_price
from sales
where event_date <= date '2024-01-31'
group by region, category
order by region, category
