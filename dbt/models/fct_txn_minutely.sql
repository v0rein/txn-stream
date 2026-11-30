select date_trunc('minute', ts) as minute, channel, count(*) as txn_count, sum(amount) as total_amount
from {{ ref('stg_txn') }}
group by all
