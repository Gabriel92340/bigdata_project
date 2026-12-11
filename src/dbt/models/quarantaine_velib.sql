{{ config(post_hook="copy {{ this }} to '{{ var('sortie', 's3://' ~ env_var('LAB_BUCKET_NAME') ~ '/bigdata_project/silver/velib') }}/quarantaine_velib.parquet' (format parquet)") }}

select
    *,
    case
        when capacite is null or capacite <= 0 then 'capacite_invalide'
        when velos < 0 or places < 0 then 'valeur_negative'
        else 'incoherence_velos_places_capacite'
    end as motif
from {{ ref('stg_velib') }}
where capacite is null or velos is null or places is null or not (capacite > 0 and velos >= 0 and places >= 0 and velos + places <= capacite)
