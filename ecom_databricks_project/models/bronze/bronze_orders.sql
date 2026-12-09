select * 
from 
    {{ source('bronze', 'orders_raw') }}