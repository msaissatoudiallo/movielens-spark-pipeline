"""
Étape 1 : Ingestion et nettoyage (bronze -> silver)
=====================================================
Lit les CSV bruts de MovieLens (ratings.csv, movies.csv) avec un schéma
explicite, type, nettoie, et écrit une couche silver en Parquet.

Pour lancer, faites :
    python src/01_ingestion.py
"""

import time
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, StringType, LongType
from pyspark.sql import functions as F

RAW_DIR = "data/ml-latest-small"
SILVER_DIR = "outputs/silver"


def get_spark():
    return (
        SparkSession.builder
        .appName("MovieLens-Pipeline")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def ingest_ratings(spark):
    """Lit ratings.csv avec schéma explicite, nettoie, type."""
    schema = StructType([
        StructField("userId", IntegerType(), nullable=False),
        StructField("movieId", IntegerType(), nullable=False),
        StructField("rating", FloatType(), nullable=False),
        StructField("timestamp", LongType(), nullable=False),
    ])

    print("\n=== INGESTION ratings.csv ===")
    df_raw = (
        spark.read
        .schema(schema)
        .option("header", True)
        .csv(f"{RAW_DIR}/ratings.csv")
    )

    n_raw = df_raw.count()
    print(f"Lignes brutes (ratings) : {n_raw}")
    df_raw.printSchema()
    df_raw.show(5)
    df_raw.describe(["rating"]).show()

    # Dérive une colonne date lisible à partir du timestamp unix
    df = df_raw.withColumn("rating_date", F.to_date(F.from_unixtime(F.col("timestamp"))))
    df = df.withColumn("rating_year", F.year("rating_date"))

    # Nettoyage : doublons exacts
    n_before_dedup = df.count()
    df = df.dropDuplicates(["userId", "movieId", "timestamp"])
    n_after_dedup = df.count()
    print(f"Doublons exacts supprimés : {n_before_dedup - n_after_dedup}")

    # Nettoyage : valeurs manquantes sur les colonnes clés
    df = df.na.drop(subset=["userId", "movieId", "rating"])

    # Nettoyage : valeurs aberrantes — la note doit être dans [0.5, 5.0] (échelle MovieLens)
    n_before_filter = df.count()
    df = df.filter((F.col("rating") >= 0.5) & (F.col("rating") <= 5.0))
    n_after_filter = df.count()
    print(f"Notes hors bornes [0.5, 5.0] écartées : {n_before_filter - n_after_filter}")

    n_final = df.count()
    pct_ecarte = round(100 * (n_raw - n_final) / n_raw, 3)
    print(f"Lignes brutes : {n_raw} | après nettoyage : {n_final} | écartées : {pct_ecarte} %")

    return df


def ingest_movies(spark):
    """Lit movies.csv avec schéma explicite, nettoie, type, explose les genres."""
    schema = StructType([
        StructField("movieId", IntegerType(), nullable=False),
        StructField("title", StringType(), nullable=False),
        StructField("genres", StringType(), nullable=True),
    ])

    print("\n=== INGESTION movies.csv ===")
    df_raw = (
        spark.read
        .schema(schema)
        .option("header", True)
        # MovieLens utilise des guillemets pour échapper les virgules dans les titres
        .option("quote", '"')
        .option("escape", '"')
        .csv(f"{RAW_DIR}/movies.csv")
    )

    n_raw = df_raw.count()
    print(f"Lignes brutes (movies) : {n_raw}")
    df_raw.printSchema()
    df_raw.show(5, truncate=False)

    # Doublons sur movieId
    df = df_raw.dropDuplicates(["movieId"])

    # Manquants : un titre est obligatoire
    df = df.na.drop(subset=["movieId", "title"])

    # Dérive l'année de sortie depuis le titre (ex: "Toy Story (1995)")
    df = df.withColumn(
        "release_year",
        F.when(
            F.regexp_extract(F.col("title"), r"\((\d{4})\)\s*$", 1) != "",
            F.regexp_extract(F.col("title"), r"\((\d{4})\)\s*$", 1)
        ).otherwise(None).cast(IntegerType())
    )

    # genres manquant -> "(no genres listed)" existe déjà dans MovieLens, on le normalise en null
    df = df.withColumn(
        "genres",
        F.when(F.col("genres") == "(no genres listed)", None).otherwise(F.col("genres"))
    )

    n_final = df.count()
    print(f"Lignes brutes : {n_raw} | après nettoyage : {n_final} | écartées : {n_raw - n_final}")

    return df


def main():
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()

    df_ratings = ingest_ratings(spark)
    df_movies = ingest_movies(spark)

    # Écriture silver en Parquet, partitionnée par rating_year (faible cardinalité, ~25 valeurs)
    print("\n=== ÉCRITURE SILVER (Parquet) ===")
    (
        df_ratings.write
        .mode("overwrite")
        .partitionBy("rating_year")
        .parquet(f"{SILVER_DIR}/ratings")
    )
    (
        df_movies.write
        .mode("overwrite")
        .parquet(f"{SILVER_DIR}/movies")
    )

    elapsed = round(time.time() - t0, 2)
    print(f"\nIngestion terminée en {elapsed} s.")
    print(f"Silver écrite dans {SILVER_DIR}/ratings (partitionné par rating_year) et {SILVER_DIR}/movies")
    print("\n>>> Aller sur http://localhost:4040 PENDANT l'exécution pour observer les jobs.")

    spark.stop()


if __name__ == "__main__":
    main()
