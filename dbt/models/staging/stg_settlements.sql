select payout_id, order_id, kind, amount, fee, settled_on, _batch_id
from {{ source('raw', 'settlements') }}
qualify row_number() over (partition by payout_id order by _batch_id desc, _file_name desc) = 1
