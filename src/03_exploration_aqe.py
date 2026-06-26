"""
Exploration A : AQE et nombre de partitions de shuffle
=========================================================
Mesure l'effet de l'Adaptive Query Execution (AQE) et du nombre de
partitions de shuffle sur l'analyse 2 (jointure + agrégation par genre).

Protocole : un seul réglage qui varie à chaque run (AQE on/off, nombre de
partitions), le reste fixe (même requête, même machine, même données).

Lancer :
    python src/03_exploration_aqe.py
"""

import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SILVER_DIR = "outputs/silver"
EXPLORATION_DIR = "outputs/exploration"


def run_requete(spark, ratings, movies, label):
    """Exécute la requête de l'analyse 2 et mesure le temps."""
    t0 = time.time()

    movies_with_genre = movies.withColumn("genre", F.explode(F.split(F.col("genres"), r"\|")))
    joined = ratings.join(movies_with_genre.select("movieId", "genre"), "movieId", "inner")
    result = (
        joined.groupBy("genre")
        .agg(F.count("rating").alias("nb_notes"), F.avg("rating").alias("note_moyenne"))
        .orderBy(F.desc("nb_notes"))
    )

    n = result.count()  # action pour déclencher l'exécution
    elapsed = round(time.time() - t0, 3)
    print(f"[{label}] {n} lignes en {elapsed} s")
    return elapsed


def main():
    resultats = []

    for aqe_enabled in [False, True]:
        for shuffle_partitions in [4, 8, 50, 200]:
            spark = (
                SparkSession.builder
                .appName(f"AQE-exploration-aqe{aqe_enabled}-part{shuffle_partitions}")
                .master("local[*]")
                .config("spark.sql.adaptive.enabled", str(aqe_enabled).lower())
                .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
                .getOrCreate()
            )
            spark.sparkContext.setLogLevel("WARN")

            ratings = spark.read.parquet(f"{SILVER_DIR}/ratings")
            movies = spark.read.parquet(f"{SILVER_DIR}/movies")

            label = f"AQE={aqe_enabled} | shuffle.partitions={shuffle_partitions}"
            elapsed = run_requete(spark, ratings, movies, label)
            resultats.append((aqe_enabled, shuffle_partitions, elapsed))

            spark.stop()
            time.sleep(1)

    print("\n=== RÉSUMÉ ===")
    print(f"{'AQE':<8}{'partitions':<12}{'temps (s)':<10}")
    for aqe, part, t in resultats:
        print(f"{str(aqe):<8}{part:<12}{t:<10}")

    with open(f"{EXPLORATION_DIR}/aqe_partitions_mesure.txt", "w") as f:
        f.write("AQE\tpartitions\ttemps_s\n")
        for aqe, part, t in resultats:
            f.write(f"{aqe}\t{part}\t{t}\n")

    print(f"\nRésultats écrits dans {EXPLORATION_DIR}/aqe_partitions_mesure.txt")
    print(">>> Pour CHAQUE run, va sur http://localhost:4040 et note le nombre de tasks par stage.")
    print(">>> Avec AQE=True, regarde si Spark fusionne les petites partitions de shuffle (coalesce).")


if __name__ == "__main__":
    main()
