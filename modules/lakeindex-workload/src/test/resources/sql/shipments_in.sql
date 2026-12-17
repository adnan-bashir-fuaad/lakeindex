-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party parser fixture: IN list and column-to-column comparison.
select
    shipment_id,
    status
from shipments
join accounts on shipments.account_id = accounts.account_id
where status in ('OPEN', 'HOLD')
  and ship_date >= date '2024-04-01'
  and close_date <= ship_date
