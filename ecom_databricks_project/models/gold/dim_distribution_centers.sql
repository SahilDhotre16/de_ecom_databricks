select * 
from 
    {{ source('gold', 'dim_distribution_centers') }}