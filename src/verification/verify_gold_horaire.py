import json
import os
import re

import pandas as pd
import s3fs

ENDPOINT = "https://" + os.environ["AWS_S3_ENDPOINT"]
BUCKET = "user-m-lebourdais-ece/bigdata_project"
BRONZE_PATTERN = f"{BUCKET}/bronze/velib/velib_*.json"
REFERENCE = f"{BUCKET}/gold/velib/gold_horaire.parquet"

fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": ENDPOINT})

frames = []
for path in sorted(fs.glob(BRONZE_PATTERN)):
    stamp = re.search(r"velib_(\d{8}T\d{6}Z)", path).group(1)
    with fs.open(path) as f:
        content = json.load(f)
    frame = pd.DataFrame(content["results"])
    frame["releve_a"] = pd.to_datetime(stamp, format="%Y%m%dT%H%M%SZ", utc=True)
    frames.append(frame)

raw = pd.concat(frames, ignore_index=True)

clean = pd.DataFrame({
    "releve_a": raw["releve_a"],
    "code_station": raw["stationcode"].astype(str),
    "capacite": pd.to_numeric(raw["capacity"]),
    "velos": pd.to_numeric(raw["numbikesavailable"]),
    "places": pd.to_numeric(raw["numdocksavailable"]),
    "maj_station": pd.to_datetime(raw["duedate"], utc=True),
})

clean = (
    clean.sort_values("releve_a")
    .drop_duplicates(subset=["code_station", "maj_station"], keep="first")
)

valid = (
    (clean["capacite"] > 0)
    & (clean["velos"] >= 0)
    & (clean["places"] >= 0)
    & (clean["velos"] + clean["places"] <= clean["capacite"])
)
silver = clean[valid].copy()

silver["heure"] = silver["maj_station"].dt.tz_convert("Europe/Paris").dt.hour
silver["taux"] = silver["velos"] / silver["capacite"]
silver["vide"] = (silver["velos"] == 0).astype(int)
silver["plein"] = (silver["places"] == 0).astype(int)

gold_pandas = (
    silver.groupby("heure")
    .agg(
        nb_releves=("heure", "size"),
        taux_velos_moyen=("taux", "mean"),
        pct_vide=("vide", "mean"),
        pct_plein=("plein", "mean"),
    )
    .reset_index()
)
gold_pandas["taux_velos_moyen"] = gold_pandas["taux_velos_moyen"].round(3)
gold_pandas["pct_vide"] = (100 * gold_pandas["pct_vide"]).round(1)
gold_pandas["pct_plein"] = (100 * gold_pandas["pct_plein"]).round(1)

print(f"Bronze files read: {len(frames)}")
print(f"Raw rows: {len(raw)} | after deduplication: {len(clean)} | silver: {len(silver)}")
print()
print("gold_horaire recomputed with pandas:")
print(gold_pandas.to_string(index=False))
print()

if not fs.exists(REFERENCE):
    print(f"Reference not found: s3://{REFERENCE}")
    print("Upload the dbt gold_horaire.parquet there to run the comparison.")
else:
    with fs.open(REFERENCE) as f:
        gold_dbt = pd.read_parquet(f)
    gold_dbt["heure"] = gold_dbt["heure"].astype(int)

    print("gold_horaire produced by dbt:")
    print(gold_dbt.to_string(index=False))
    print()

    merged = gold_pandas.merge(
        gold_dbt, on="heure", how="outer", suffixes=("_pandas", "_dbt"), indicator=True
    )
    missing = merged[merged["_merge"] != "both"]
    print(f"Hours present on one side only: {len(missing)}")

    both = merged[merged["_merge"] == "both"]
    for column in ["nb_releves", "taux_velos_moyen", "pct_vide", "pct_plein"]:
        difference = (both[f"{column}_pandas"] - both[f"{column}_dbt"]).abs().max()
        print(f"Max difference on {column}: {difference}")

