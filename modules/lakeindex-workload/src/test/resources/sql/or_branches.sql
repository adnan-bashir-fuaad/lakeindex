-- SPDX-FileCopyrightText: 2026 Adnan Bashir
-- SPDX-License-Identifier: Apache-2.0
-- First-party parser fixture: OR branches with repeated predicates.
select items.item_id
from items
join catalogs on items.catalog_id = catalogs.catalog_id
where (catalogs.brand = 'ALPHA'
       and items.batch_size = 1
       and items.channel = 'WEB'
       and items.priority = 'HIGH')
   or (catalogs.brand = 'BETA'
       and items.batch_size >= 10
       and items.channel = 'STORES'
       and items.priority = 'LOW')
   or (catalogs.brand = 'GAMMA'
       and items.batch_size <= 20
       and items.channel = 'MAIL'
       and items.priority = 'URGENT')
