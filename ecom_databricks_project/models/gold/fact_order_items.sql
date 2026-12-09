select * 
from 
    {{ source('gold', 'fact_order_items') }}