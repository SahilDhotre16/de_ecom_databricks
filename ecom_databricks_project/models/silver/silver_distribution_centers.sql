select * 
from 
    {{ source('silver', 'silver_distribution_centers') }}