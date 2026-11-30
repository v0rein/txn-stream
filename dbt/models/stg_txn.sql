-- keep the latest delivery per txn_id (at-least-once upstream); rejects land in quarantine_txn
select distinct on (txn_id) txn_id, account, amount, type, channel, ts, ingested_at
from {{ source('bronze', 'txn') }}
where amount > 0
order by txn_id, ingested_at desc
