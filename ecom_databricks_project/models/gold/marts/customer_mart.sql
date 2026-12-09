select * 
from 
    {{ source('gold', 'customer_mart') }}