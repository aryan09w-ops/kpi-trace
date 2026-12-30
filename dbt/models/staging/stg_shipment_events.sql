-- Couriers repeat rows and re-send files. The latest delivery of each event wins.
select awb, order_id, courier, event, event_at, freight, _batch_id
from {{ source('raw', 'shipment_events') }}
qualify row_number() over (partition by awb, event order by _batch_id desc, _file_name desc, freight desc) = 1
