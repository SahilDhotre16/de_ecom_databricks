select * 
from 
    {{ source('bronze', 'products_raw') }}