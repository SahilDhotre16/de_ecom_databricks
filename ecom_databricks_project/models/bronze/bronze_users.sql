select * 
from 
    {{ source('bronze', 'users_raw') }}