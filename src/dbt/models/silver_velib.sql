{{ config(post_hook="copy {{ this }} to '{{ var('sortie', 's3://' ~ env_var('LAB_BUCKET_NAME') ~ '/bigdata_project/silver/velib') }}/silver_velib.parquet' (format parquet)") }}

select * from {{ ref('stg_velib') }}
where capacite > 0 and velos >= 0 and places >= 0 and velos + places <= capacite
