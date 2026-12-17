-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party parser fixture: three-table join with string, date and numeric predicates.
select
    customers.segment,
    orders.order_date,
    sum(orders.amount) as total_amount
from customers
join orders on customers.customer_id = orders.customer_id
join line_items on line_items.order_id = orders.order_id
where customers.segment = 'RETAIL'
  and orders.order_date < date '2024-02-01'
  and line_items.ship_date > date '2024-01-01'
  and line_items.quantity > 10
group by customers.segment, orders.order_date
order by customers.segment, orders.order_date
