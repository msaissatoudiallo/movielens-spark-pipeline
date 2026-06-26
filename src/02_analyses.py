"""
Étape 2 : Transformation et analyses (silver -> gold)
=======================================================
Relit la couche silver (Parquet), exécute 3 analyses (agrégation, jointure,
window function) et une optimisation mesurée (broadcast join).

Lancer :
    python src/02_analyses.py
"""

import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER_DIR = "outputs/silver"
GOLD_DIR = "outputs/gold"


def get_spark():
    return (
        SparkSession.builder
        .appName("MovieLens-Analyses")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def analyse_1_agregation(ratings, movies):
    """
    Question métier : quels sont les films les mieux notés, en ne retenant
    que les films ayant un nombre minimum de votes (sinon un film avec 2 votes
    de 5.0 écraserait tout) ?
    """
    print("\n=== ANALYSE 1 : AGRÉGATION — films les mieux notés (seuil de votes) ===")

    SEUIL_VOTES = 50

    stats = (
        ratings.groupBy("movieId")
        .agg(
            F.count("rating").alias("nb_votes"),
            F.round(F.avg("rating"), 2).alias("note_moyenne"),
            F.round(F.stddev("rating"), 2).alias("ecart_type"),
        )
        .filter(F.col("nb_votes") >= SEUIL_VOTES)
    )

    result = (
        stats.join(movies.select("movieId", "title", "genres"), "movieId", "inner")
        .select("title", "genres", "nb_votes", "note_moyenne", "ecart_type")
        .orderBy(F.desc("note_moyenne"))
    )

    result.show(15, truncate=False)
    return result


def analyse_2_jointure(ratings, movies):
    """
    Question métier : quelle est la popularité (nombre de notes) et la note
    moyenne par genre de film ? Un film avec plusieurs genres compte dans
    chacun.
    """
    print("\n=== ANALYSE 2 : JOINTURE — popularité et note moyenne par genre ===")

    movies_with_genre = movies.withColumn("genre", F.explode(F.split(F.col("genres"), r"\|")))

    joined = ratings.join(movies_with_genre.select("movieId", "genre"), "movieId", "inner")

    result = (
        joined.groupBy("genre")
        .agg(
            F.count("rating").alias("nb_notes"),
            F.round(F.avg("rating"), 2).alias("note_moyenne"),
            F.countDistinct("movieId").alias("nb_films"),
        )
        .orderBy(F.desc("nb_notes"))
    )

    result.show(25, truncate=False)
    return result


def analyse_3_window(ratings, movies):
    """
    Question métier : pour chaque genre, quels sont les 3 films les mieux
    notés (classement intra-groupe) parmi les films ayant au moins 20 votes ?
    """
    print("\n=== ANALYSE 3 : WINDOW FUNCTION — top 3 par genre ===")

    SEUIL_VOTES = 20

    stats = (
        ratings.groupBy("movieId")
        .agg(F.count("rating").alias("nb_votes"), F.round(F.avg("rating"), 2).alias("note_moyenne"))
        .filter(F.col("nb_votes") >= SEUIL_VOTES)
    )

    movies_with_genre = movies.withColumn("genre", F.explode(F.split(F.col("genres"), r"\|")))

    joined = stats.join(movies_with_genre.select("movieId", "title", "genre"), "movieId", "inner")

    window_spec = Window.partitionBy("genre").orderBy(F.desc("note_moyenne"))

    result = (
        joined.withColumn("rang", F.row_number().over(window_spec))
        .filter(F.col("rang") <= 3)
        .select("genre", "rang", "title", "note_moyenne", "nb_votes")
        .orderBy("genre", "rang")
    )

    result.show(30, truncate=False)
    return result


def optimisation_broadcast(ratings, movies):
    """
    Optimisation : broadcast join de `movies` (petite table, ~9700 lignes)
    dans la jointure avec `ratings` (grosse table, ~100k lignes).
    Mesure le temps et compare le plan avant/après.
    """
    print("\n=== OPTIMISATION : broadcast join ===")

    # --- SANS broadcast explicite (mais AQE peut quand même le faire automatiquement) ---
    spark = ratings.sql_ctx.sparkSession
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")  # désactive l'auto-broadcast pour comparer franchement

    t0 = time.time()
    sans_broadcast = ratings.join(movies, "movieId", "inner")
    sans_broadcast.count()  # action pour déclencher l'exécution réelle
    t_sans = round(time.time() - t0, 3)
    print(f"Sans broadcast : {t_sans} s")
    print("Plan (sans broadcast) :")
    sans_broadcast.explain()

    # --- AVEC broadcast explicite ---
    t0 = time.time()
    avec_broadcast = ratings.join(F.broadcast(movies), "movieId", "inner")
    avec_broadcast.count()
    t_avec = round(time.time() - t0, 3)
    print(f"Avec broadcast explicite : {t_avec} s")
    print("Plan (avec broadcast) :")
    avec_broadcast.explain()

    # Remet le seuil par défaut pour le reste du script
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")

    print(f"\nRésumé : sans={t_sans}s | avec={t_avec}s")
    return t_sans, t_avec


def main():
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    ratings = spark.read.parquet(f"{SILVER_DIR}/ratings")
    movies = spark.read.parquet(f"{SILVER_DIR}/movies")

    # Un DataFrame réutilisé plusieurs fois dans les analyses -> bon candidat au cache
    movies.cache()
    movies.count()  # force le cache à se matérialiser

    print(f"Ratings : {ratings.count()} lignes | Movies : {movies.count()} lignes")

    r1 = analyse_1_agregation(ratings, movies)
    r2 = analyse_2_jointure(ratings, movies)
    r3 = analyse_3_window(ratings, movies)

    t_sans, t_avec = optimisation_broadcast(ratings, movies)

    print("\n=== ÉCRITURE GOLD ===")
    r1.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{GOLD_DIR}/top_films_notes")
    r2.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{GOLD_DIR}/popularite_par_genre")
    r3.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{GOLD_DIR}/top3_par_genre")

    with open(f"{GOLD_DIR}/optimisation_mesure.txt", "w") as f:
        f.write(f"Sans broadcast : {t_sans} s\nAvec broadcast : {t_avec} s\n")

    print(f"\nGold écrite dans {GOLD_DIR}/")
    print(">>> Aller sur http://localhost:4040 PENDANT l'exécution pour observer le DAG, les stages, les shuffles.")

    movies.unpersist()
    input("\n>>> Spark UI encore active sur http://localhost:4040 — vous allez regarder les jobs, puis appuiez sur Entrée ici pour fermer Spark.\n")
    spark.stop()


if __name__ == "__main__":
    main()
