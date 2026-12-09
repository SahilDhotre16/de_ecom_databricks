select * 
from 
    {{ source('gold', 'dim_users') }}