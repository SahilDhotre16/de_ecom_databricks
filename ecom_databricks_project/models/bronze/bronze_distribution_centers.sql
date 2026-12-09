select * 
from 
    {{ source('bronze', 'distribution_centers_raw') }}