select * 
from 
    {{ source('silver', 'silver_orders') }}