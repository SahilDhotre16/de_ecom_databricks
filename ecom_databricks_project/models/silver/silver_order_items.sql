select * 
from 
    {{ source('silver', 'silver_order_items') }}