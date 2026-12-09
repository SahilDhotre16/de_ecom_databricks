select * 
from 
    {{ source('gold', 'sales_mart') }}