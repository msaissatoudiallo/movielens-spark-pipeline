"""
Exploration B : UDF, pandas_udf et fonction native
=====================================================
Écrit la même transformation de trois façons et compare les temps.
Transformation choisie : normaliser chaque note sur une échelle 0-100
(rating / 5.0 * 100), arrondie à l'entier.

C'est une transformation volontairement simple : l'idée n'est PAS de
montrer qu'une UDF est plus lente sur un calcul complexe, mais de montrer
le COÛT INTRINSÈQUE de la sérialisation/désérialisation Python pour une
opération que Spark sait déjà faire nativement.

Lancer :
    python src/03_exploration_udf.py
"""

import time
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

SILVER_DIR = "outputs/silver"
EXPLORATION_DIR = "outputs/exploration"


def get_spark():
    return (
        SparkSession.builder
        .appName("UDF-exploration")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def methode_native(df):
    """Fonction native Spark (Catalyst optimisé, exécution JVM)."""
    t0 = time.time()
    result = df.withColumn("rating_100", F.round(F.col("rating") / 5.0 * 100).cast(IntegerType()))
    n = result.count()
    elapsed = round(time.time() - t0, 3)
    print(f"[Natif]       {n} lignes en {elapsed} s")
    return elapsed


def methode_udf_python(df):
    """UDF Python classique : sérialise ligne par ligne entre JVM et process Python."""
    @F.udf(returnType=IntegerType())
    def normaliser(rating):
        return round(rating / 5.0 * 100)

    t0 = time.time()
    result = df.withColumn("rating_100", normaliser(F.col("rating")))
    n = result.count()
    elapsed = round(time.time() - t0, 3)
    print(f"[UDF Python]  {n} lignes en {elapsed} s")
    return elapsed


def methode_pandas_udf(df):
    """pandas_udf : traite des batches (Arrow), pas ligne par ligne. Moins de coût de sérialisation."""
    @F.pandas_udf(IntegerType())
    def normaliser_batch(rating: pd.Series) -> pd.Series:
        return (rating / 5.0 * 100).round().astype(int)

    t0 = time.time()
    result = df.withColumn("rating_100", normaliser_batch(F.col("rating")))
    n = result.count()
    elapsed = round(time.time() - t0, 3)
    print(f"[pandas_udf]  {n} lignes en {elapsed} s")
    return elapsed


def main():
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    ratings = spark.read.parquet(f"{SILVER_DIR}/ratings")
    ratings.cache()
    ratings.count()  # matérialise le cache une fois, pour ne pas mesurer la lecture disque dans les 3 essais

    print(f"Dataset : {ratings.count()} lignes\n")

    # On répète chaque méthode pour limiter le bruit de mesure (JIT, cache OS, etc.)
    resultats = {"natif": [], "udf": [], "pandas_udf": []}

    for i in range(3):
        print(f"--- Passe {i+1}/3 ---")
        resultats["natif"].append(methode_native(ratings))
        resultats["udf"].append(methode_udf_python(ratings))
        resultats["pandas_udf"].append(methode_pandas_udf(ratings))

    print("\n=== RÉSUMÉ (moyenne sur 3 passes) ===")
    lignes = []
    for methode, temps in resultats.items():
        moyenne = round(sum(temps) / len(temps), 3)
        print(f"{methode:<12} : {temps} -> moyenne {moyenne} s")
        lignes.append(f"{methode}\t{temps}\tmoyenne={moyenne}")

    with open(f"{EXPLORATION_DIR}/udf_comparaison_mesure.txt", "w") as f:
        f.write("methode\ttemps_par_passe\tmoyenne\n")
        f.write("\n".join(lignes) + "\n")

    print(f"\nRésultats écrits dans {EXPLORATION_DIR}/udf_comparaison_mesure.txt")
    print(">>> Sur http://localhost:4040, compare le nombre de jobs Python (BatchEvalPython) entre UDF et pandas_udf.")

    ratings.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
