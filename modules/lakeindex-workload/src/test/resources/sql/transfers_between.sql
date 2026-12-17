-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party parser fixture: BETWEEN predicates with date and numeric literals.
select
    account_id,
    sum(amount) as total_amount
from transfers
where posted_date between date '2024-01-01' and date '2024-03-31'
  and fee between 2.5 and 7.5
  and units >= 12
group by account_id
