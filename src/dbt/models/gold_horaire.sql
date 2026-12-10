{{ config(post_hook="copy {{ this }} to '{{ var('sortie_gold', 's3://' ~ env_var('LAB_BUCKET_NAME') ~ '/bigdata_project/gold/velib') }}/gold_horaire.parquet' (format parquet)") }}

select
    extract(hour from (maj_station at time zone 'Europe/Paris'))::integer as heure,
    count(*) as nb_releves,
    round(avg(velos::double / capacite), 3) as taux_velos_moyen,
    round(100 * avg((velos = 0)::integer), 1) as pct_vide,
    round(100 * avg((places = 0)::integer), 1) as pct_plein
from {{ ref('silver_velib') }}
group by 1
order by 1
