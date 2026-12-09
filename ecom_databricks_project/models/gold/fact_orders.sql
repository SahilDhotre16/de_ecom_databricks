select * 
from 
    {{ source('gold', 'fact_orders') }}