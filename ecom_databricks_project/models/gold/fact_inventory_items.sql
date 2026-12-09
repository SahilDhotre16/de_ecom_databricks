select * 
from 
    {{ source('gold', 'fact_inventory_items') }}