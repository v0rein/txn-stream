-- amount > 3 stddev above that account's mean
-- ponytail: batch z-score over the whole table, not a rolling/streaming baseline; upgrade to a windowed
--   per-account baseline (range between N days preceding) or incremental model when volume or drift matters.
with s as (
  select *,
    avg(amount) over (partition by account) as mu,
    stddev(amount) over (partition by account) as sd,
    count(*) over (partition by account) as n
  from {{ ref('stg_txn') }}
)
select txn_id, account, amount, ts, (amount - mu) / nullif(sd, 0) as zscore
from s
-- n >= 30: max possible z is (n-1)/sqrt(n), only >3 from n=11; 30 is the usual rule of thumb for a usable mean/sd
where n >= 30 and (amount - mu) / nullif(sd, 0) > 3
