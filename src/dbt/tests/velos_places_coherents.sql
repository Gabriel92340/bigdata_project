select *
from {{ ref('silver_velib') }}
where velos + places > capacite
