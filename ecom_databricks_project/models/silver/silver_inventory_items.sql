select * 
from 
    {{ source('silver', 'silver_inventory_items') }}