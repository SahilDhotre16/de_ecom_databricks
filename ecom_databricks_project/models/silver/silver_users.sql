select * 
from 
    {{ source('silver', 'silver_users') }}