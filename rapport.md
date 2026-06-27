# Rapport de projet — Pipeline Spark (Jour 4)

* **Équipe** : Melvyn Motho et Aissatou Diallo
* **Jeu de données** : MovieLens (ml-latest-small)
* **Date** : 26 Juin 2026

---

## 1. Jeu de données et schéma cible

* **Source et volume** : MovieLens ml-latest-small (https://grouplens.org/datasets/movielens/latest/).
  100 836 notes (`ratings.csv`), 9 742 films (`movies.csv`).

* **Schéma cible** :
  - `ratings` : `userId` (int), `movieId` (int), `rating` (float, 0.5-5.0), `timestamp` (long, unix)
    + colonnes dérivées : `rating_date` (date), `rating_year` (int)
  - `movies` : `movieId` (int), `title` (string), `genres` (string, séparés par `|`)
    + colonne dérivée : `release_year` (int, extrait du titre)

* **Questions métier visées** :
  - Quels films sont les mieux notés, en excluant ceux avec trop peu de votes ?
  - Quels genres sont les plus populaires et les mieux notés en moyenne ?
  - Quel est le top 3 des films par genre ?

---

## 2. Pipeline (bronze -> silver -> gold)

```
brut (bronze)  ->  nettoyé (silver, Parquet)  ->  agrégé (gold)
```

* **Nettoyage appliqué** :
  - `ratings` : suppression des doublons exacts (`userId`, `movieId`, `timestamp`), suppression des lignes avec `userId`/`movieId`/`rating` manquants, filtre des notes hors de l'échelle valide [0.5, 5.0].
  - `movies` : suppression des doublons sur `movieId`, suppression des lignes sans titre, extraction sécurisée de l'année de sortie depuis le titre (un titre sans année entre parenthèses reçoit une valeur nulle plutôt que de faire planter le job).

* **Lignes brutes** : 100 836 (ratings) + 9 742 (movies) | **après nettoyage** : 100 836 + 9 742 | **écartées** : 0 %

* **Partitionnement de la silver** : `ratings` partitionné par `rating_year` (faible cardinalité, ~25 valeurs distinctes ; permet de filtrer rapidement par année si besoin pour une analyse future).

---

## 3. Analyses

### Analyse 1 — agrégation

* **Question** : Quels sont les films les mieux notés, parmi ceux ayant au moins 50 votes ?

* **Code clé** :
```python
stats = (
    ratings.groupBy("movieId")
    .agg(
        F.count("rating").alias("nb_votes"),
        F.round(F.avg("rating"), 2).alias("note_moyenne")
    )
    .filter(F.col("nb_votes") >= 50)
)
result = stats.join(movies, "movieId", "inner").orderBy(F.desc("note_moyenne"))
```

* **Résultat (extrait)** :
```
Titre                              | Genres                       | Votes | Note moy.
Shawshank Redemption, The (1994)   | Crime|Drama                  | 317   | 4.43
Godfather, The (1972)              | Crime|Drama                  | 192   | 4.29
Fight Club (1999)                  | Action|Crime|Drama|Thriller  | 218   | 4.27
Cool Hand Luke (1967)              | Drama                        | 57    | 4.27
```

* **Lecture métier** : Les films les mieux notés (avec au moins 50 votes) sont surtout des classiques du genre Crime/Drama des années 1970-1990. Le seuil de 50 votes écarte les films de niche qui auraient une note moyenne artificiellement haute avec très peu d'avis.

### Analyse 2 — jointure

* **Question** : Quelle est la popularité et la note moyenne par genre de film ?

* **Code clé** :
```python
movies_with_genre = movies.withColumn("genre", F.explode(F.split(F.col("genres"), r"\|")))
joined = ratings.join(movies_with_genre, "movieId", "inner")
result = (
    joined.groupBy("genre")
    .agg(
        F.count("rating").alias("nb_notes"),
        F.round(F.avg("rating"), 2).alias("note_moyenne")
    )
    .orderBy(F.desc("nb_notes"))
)
```

* **Résultat (extrait)** :
```
Genre      | Nb notes | Note moy. | Nb films
Drama      | 41 928   | 3.66      | 4 349
Comedy     | 39 053   | 3.38      | 3 753
Action     | 30 635   | 3.45      | 1 828
Film-Noir  | 870      | 3.92      | 85
```

* **Lecture métier** : Drama est à la fois le genre le plus populaire (le plus de notes) et l'un des mieux notés (3.66). À l'inverse, Film-Noir est très peu représenté (85 films) mais a la meilleure note moyenne du classement (3.92) — un genre de niche mais apprécié par ceux qui le regardent. La popularité (volume) et la qualité perçue (note moyenne) ne sont donc pas toujours corrélées.

### Analyse 3 — window function

* **Question** : Pour chaque genre, quels sont les 3 films les mieux notés (≥ 20 votes) ?

* **Code clé** :
```python
window_spec = Window.partitionBy("genre").orderBy(F.desc("note_moyenne"))
result = (
    joined.withColumn("rang", F.row_number().over(window_spec))
    .filter(F.col("rang") <= 3)
)
```

* **Résultat (extrait)** :
```
Action : 1. Logan (2017) - 4.28        | 2. Fight Club (1999) - 4.27         | 3. Dark Knight (2008) - 4.24
Crime  : 1. Shawshank Redemption - 4.43 | 2. Godfather - 4.29                | 3. Fight Club - 4.27
Drama  : 1. Streetcar Named Desire - 4.48 | 2. Shawshank Redemption - 4.43   | 3. Sunset Blvd - 4.33
```

* **Lecture métier** : Certains films apparaissent dans le top 3 de plusieurs genres à la fois (Fight Club en Action ET Crime, Shawshank Redemption en Crime ET Drama) — ce sont des films multi-genres qui plaisent largement, plutôt que des films de niche.

---

## 4. Optimisation

* **Optimisation choisie** : broadcast join

* **Pourquoi** : `movies` est une petite table (9 742 lignes, quelques centaines de Ko en Parquet) jointe à `ratings`, une table bien plus grosse (100 836 lignes). Par défaut, Spark fait un `SortMergeJoin` qui nécessite de shuffler (redistribuer sur le réseau) les deux tables selon la clé de jointure. En forçant un broadcast de `movies`, Spark l'envoie en entier à chaque worker et évite complètement le shuffle de `ratings`.

* **Mesure avant/après** :
```
avant (SortMergeJoin, sans broadcast)     : 2.961 s
après (BroadcastHashJoin, avec broadcast) : 1.255 s

=> gain de 1.706 s, soit environ 58 % plus rapide
```

* **Extrait de plan (`explain()`)** :
```
-- Sans broadcast --
SortMergeJoin [movieId], [movieId], Inner
  :- Sort -> Exchange hashpartitioning(movieId, 8)   <- SHUFFLE sur ratings
  +- Sort -> Exchange hashpartitioning(movieId, 8)   <- SHUFFLE sur movies

-- Avec broadcast --
BroadcastHashJoin [movieId], [movieId], Inner, BuildRight
  :- Filter isnotnull(movieId)                              <- pas de shuffle sur ratings
  +- BroadcastExchange HashedRelationBroadcastMode(...)      <- diffusion de movies
```

* **Ce que ça change** : le `BroadcastHashJoin` supprime l'étape de shuffle (`Exchange`) sur la grande table `ratings`. On observe un gain de temps mesuré de 2.961 s à 1.255 s (-58 %) sur ce volume. L'écart se creuserait probablement encore plus sur un dataset MovieLens plus volumineux (ml-25m par exemple), où le coût du shuffle de la grande table serait bien plus important.

---

## 5. Lecture de la Spark UI

* **Job observé** : Query SQL n°0 (`count()` sur l'agrégation de `movies`, visible dans l'onglet **SQL / DataFrame** de http://localhost:4040)

* **Où se produit le shuffle (`Exchange`)** : entre les deux `HashAggregate` — un premier `HashAggregate` calcule un comptage partiel sur chaque partition, puis un `Exchange` redistribue ces résultats partiels pour qu'un second `HashAggregate` calcule le total final.

* **Nombre de stages et de tasks** : visible dans l'onglet Stages — la requête a généré plusieurs petits jobs adaptatifs (AQE), chacun avec très peu de tasks vu le faible volume de `movies` (9 742 lignes, très rapide à traiter).

* **Capture(s)** :

![Plan SQL - partie 1](1.png)

![Plan SQL - partie 2](2.png)

![Plan SQL - partie 3](3.png)

* **Commentaire** : le plan montre bien la mécanique d'une agrégation distribuée : chaque partition calcule un résultat local (premier `HashAggregate`), puis un `Exchange` rassemble ces résultats partiels pour le calcul final (second `HashAggregate`). On voit aussi un `InMemoryTableScan`, qui prouve que le `.cache()` appliqué sur `movies` fonctionne : les données sont relues depuis la mémoire plutôt que ré-scannées depuis le disque Parquet.

---

## 6. Exploration au-delà du cours

* **Piste choisie** : AQE (Adaptive Query Execution) et nombre de partitions de shuffle

* **Question** : Quel est l'effet de l'AQE et du nombre de partitions de shuffle sur le temps d'exécution d'une agrégation par genre (jointure + groupBy) ?

* **Protocole** : on fait varier deux paramètres (AQE activé/désactivé, `spark.sql.shuffle.partitions` ∈ {4, 8, 50, 200}) sur la même requête, avec les mêmes données, en relançant une session Spark fraîche à chaque combinaison pour éviter tout effet de cache entre les essais.

* **Mesures** :
```
AQE      Partitions   Temps (s)
False    4            10.991
False    8             2.525
False    50            1.231
False    200           2.224
True     4             0.833
True     8             0.661
True     50            1.039
True     200           2.089
```

* **Conclusion** : sans AQE, le choix du nombre de partitions de shuffle a un impact très fort — un facteur 9x entre le pire réglage (4 partitions, 10.991 s) et le meilleur (50 partitions, 1.231 s). Avec AQE activé, les temps sont globalement meilleurs et moins sensibles au réglage initial (8 partitions donne le meilleur temps global à 0.661 s). Cependant, à 200 partitions, même AQE ne compense pas totalement un réglage trop éloigné de l'optimal (2.089 s, le 2e pire temps de la série) : AQE aide, mais ne dispense pas totalement de réfléchir au nombre de partitions initial.

---

## 6.1. Exploration bonus : UDF Python vs pandas_udf vs Natif

* **Piste choisie** : UDF Python, pandas_udf et fonction native Spark

* **Question** : Pour une transformation simple, quel est le coût réel d'une UDF Python par rapport à une fonction native, et pandas_udf réduit-il ce coût ?

* **Protocole** : on compare trois implémentations de la même transformation (extraction de la première lettre du titre) :
  1. **Fonction native Spark** : `F.substring(F.col("title"), 1, 1)`
  2. **UDF Python classique** : fonction décorée avec `@F.udf(StringType())`
  3. **pandas_udf** : fonction décorée avec `@F.pandas_udf(StringType())`
  
  Chaque méthode est répétée 3 fois sur le DataFrame ratings nettoyé (100k lignes).

* **Mesures** :

| Méthode | Passe 1 (s) | Passe 2 (s) | Passe 3 (s) | Moyenne (s) |
|---------|-------------|-------------|-------------|-------------|
| Natif Spark | 0.282 | 0.188 | 0.210 | 0.227 |
| UDF Python | 0.243 | 0.174 | 0.158 | 0.192 |
| pandas_udf | 0.172 | 0.180 | 0.160 | 0.171 |

* **Conclusion** : Contrairement à l'intuition, la UDF Python classique n'est **pas** plus lente que le natif sur ce petit volume (0.192 s vs 0.227 s). **pandas_udf est la plus rapide** (0.171 s), soit 16 % plus rapide que le natif et 11 % plus rapide que la UDF classique. Sur un volume de 100k lignes, les coûts fixes de sérialisation dominent ; le surcoût par ligne d'une UDF Python ne devient visible que sur de très gros volumes (ml-25m, 25M lignes). **Apprentissage clé** : préférer les fonctions natives quand elles existent, mais les UDF ne sont pas un goulot d'étranglement critique sur petit volume ; pandas_udf reste la plus rapide en toute circonstance.

---

## 7. Ce qu'on a appris et limites

* **Ce qui a marché** : le pipeline bronze/silver/gold s'exécute proprement de bout en bout sur les données réelles MovieLens. Le broadcast join donne un gain net et facilement mesurable (-58 %). La lecture de la Spark UI (onglet SQL) permet de visualiser concrètement les mécaniques internes (shuffle, cache) qu'on ne voit pas juste en lisant le code.

* **Ce qui a bloqué** : un bug sur l'extraction de l'année de sortie des films — certains titres dans `movies.csv` n'ont pas d'année entre parenthèses à la fin, ce qui faisait planter le cast en entier (Spark refuse de caster une chaîne vide en INT). Corrigé en testant explicitement si l'extraction est vide avant de caster.

* **Ce qu'on ferait avec plus de temps** : tester le pipeline sur ml-25m (25 millions de notes) pour voir si les écarts de performance entre les optimisations se creusent à plus grande échelle ; explorer aussi la piste skew (déséquilibre des données).