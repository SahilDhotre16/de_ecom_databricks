select * 
from 
    {{ source('gold', 'dim_products') }}