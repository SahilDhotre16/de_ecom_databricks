select * 
from 
    {{ source('bronze', 'inventory_items_raw') }}