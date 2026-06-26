# Sources open data pour le cours Apache Spark

Inventaire des jeux de données ouverts utilisés dans la formation, pour illustrer Spark
à la fois comme outil d'ingestion et comme moteur de calcul distribué.

Statut de vérification : les sources marquées "Vérifié le 2026-06-21" ont été confirmées
en ligne le jour de la rédaction (recherche web). Les autres reposent sur des patterns
d'URL stables et bien connus, à reconfirmer avec le script `data/download.sh` avant la session.

Convention : pas de clé d'API requise sauf mention contraire. Toujours vérifier la licence
avant un usage autre que pédagogique.

---

## 5. MovieLens (notes de films, GroupLens)

Le classique pour parler de jointures, d'agrégations et d'introduction à MLlib (recommandation ALS).

- Page : https://grouplens.org/datasets/movielens/ (Vérifié le 2026-06-21)
- Téléchargements :
  - Petit (TP rapide) : `https://files.grouplens.org/datasets/movielens/ml-latest-small.zip`
  - 25 millions de notes : `https://files.grouplens.org/datasets/movielens/ml-25m.zip`
- Format : CSV (ratings.csv, movies.csv, tags.csv, links.csv)
- Volume : ml-25m = 25 000 095 notes, 62 423 films, 162 541 utilisateurs
- Licence : usage recherche et éducation, citation demandée (voir README GroupLens)

Intérêt pédagogique : jointures ratings + movies, films les mieux notés, popularité, et
démonstration MLlib avec l'algorithme ALS de recommandation.

