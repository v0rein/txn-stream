-- every bronze row stg_txn does not keep, with why. stg_txn + quarantine_txn = bronze, no overlap.
select txn_id, account, amount, type, channel, ts, ingested_at, 'non_positive_amount' as reason
from {{ source('bronze', 'txn') }}
where amount is null or amount <= 0

union all

select txn_id, account, amount, type, channel, ts, ingested_at, 'superseded_duplicate' as reason
from (
  select *, row_number() over (partition by txn_id order by ingested_at desc) as rn
  from {{ source('bronze', 'txn') }}
  where amount > 0
)
where rn > 1
