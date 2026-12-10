{{ config(materialized='view') }}

with brut as (
    select
        regexp_extract(filename, 'velib_(\d{8}T\d{6}Z)', 1) as horodatage,
        unnest(results) as r
    from read_json('{{ var("bronze", "s3://" ~ env_var("LAB_BUCKET_NAME") ~ "/bigdata_project/bronze/velib") }}/velib_*.json', filename = true)
),

type as (
    select
        (strptime(horodatage, '%Y%m%dT%H%M%SZ') at time zone 'UTC') as releve_a,
        r.stationcode::varchar as code_station,
        trim(r.name) as nom,
        r.capacity::integer as capacite,
        r.numbikesavailable::integer as velos,
        r.numdocksavailable::integer as places,
        (r.is_renting = 'OUI') as location_ouverte,
        (r.is_returning = 'OUI') as retour_ouvert,
        r.duedate::timestamptz as maj_station,
        r.nom_arrondissement_communes as commune
    from brut
)

select * from type
qualify row_number() over (partition by code_station, maj_station order by releve_a) = 1
