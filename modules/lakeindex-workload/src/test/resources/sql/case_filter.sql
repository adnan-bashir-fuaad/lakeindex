-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party parser fixture: CASE condition is not a data-skipping filter.
select
    products.product_id,
    sum(case when orders.region = 'EAST' then orders.revenue else 0 end) as east_revenue
from products
join orders on products.product_id = orders.product_id
where orders.sale_date >= date '2024-05-01'
  and orders.sale_date < date '2024-06-01'
group by products.product_id
