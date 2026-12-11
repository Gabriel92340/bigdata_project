{{ config(post_hook="copy {{ this }} to '{{ var('sortie_gold', 's3://' ~ env_var('LAB_BUCKET_NAME') ~ '/bigdata_project/gold/velib') }}/gold_stations.parquet' (format parquet)") }}

select
    code_station,
    any_value(nom) as nom,
    any_value(capacite) as capacite,
    count(*) as nb_releves,
    round(100 * avg((velos = 0)::integer), 1) as pct_vide,
    round(100 * avg((places = 0)::integer), 1) as pct_plein
from {{ ref('silver_velib') }}
where location_ouverte and retour_ouvert
group by 1
having count(*) >= 5
order by pct_vide desc, pct_plein desc
