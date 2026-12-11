select 1
from (select count(*) as n from {{ ref('stg_velib') }}) as brut,
     (select count(*) as n from {{ ref('silver_velib') }}) as silver,
     (select count(*) as n from {{ ref('quarantaine_velib') }}) as quarantaine
where brut.n <> silver.n + quarantaine.n
