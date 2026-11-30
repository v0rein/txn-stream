-- amount > 3 stddev above that account's mean
with s as (
  select *, avg(amount) over (partition by account) as mu, stddev(amount) over (partition by account) as sd
  from {{ ref('stg_txn') }}
)
select txn_id, account, amount, ts, (amount - mu) / nullif(sd, 0) as zscore
from s where (amount - mu) / nullif(sd, 0) > 3
