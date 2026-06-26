# Pipeline MovieLens — Jour 4 Spark

## Installation (une seule fois, Windows + VS Code)

Ouvrir un terminal dans VS Code (`Ctrl+\``), puis :

```powershell
python -m venv env
env\Scripts\activate
```

Si l'activation échoue avec une erreur "exécution de scripts désactivée" :
```powershell
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
```
puis relancer `env\Scripts\activate`.

Une fois `(env)` affiché au début de la ligne :

Créer un fichier `requirements.txt` et metter 'pyspark pyarrow pandas' chacun à la ligne

Ensuite:
```powershell
pip install -r requirements.txt
```

`pyarrow` est nécessaire pour le script `03_exploration_udf.py` (pandas_udf). Sans lui, ce script plante avec une erreur claire — c'est normal, installez juste pyarrow.

Vérifier que Java est installé (Spark en a besoin) :
```powershell
java -version
```
S'il manque, installer un JDK 11, 17 ou 21.

## Récupérer les données

Le script `download.sh` est en Bash et ne fonctionne pas nativement sur Windows. À la place, en PowerShell :

```powershell
cd data
Invoke-WebRequest -Uri "https://files.grouplens.org/datasets/movielens/ml-latest-small.zip" -OutFile "ml-latest-small.zip"
Expand-Archive -Path "ml-latest-small.zip" -DestinationPath "."
cd ..
```

Cela donne `data/ml-latest-small/` avec `ratings.csv`, `movies.csv`, `tags.csv`, `links.csv`. Seuls `ratings.csv` et `movies.csv` sont utilisés par ce pipeline ; `tags.csv` et `links.csv` peuvent rester sans être utilisés.

## Lancer le pipeline, étape par étape

Avant de lancer un script, créer les dossiers de sortie s'ils n'existent pas encore (sur Windows, les scripts ne les créent pas automatiquement) :
```powershell
mkdir outputs\silver, outputs\gold, outputs\exploration
```

**Étape 1 — Ingestion et nettoyage (bronze → silver) :**
```powershell
python src/01_ingestion.py
```
Durée observée : ~17 s. Résultat obtenu : 100 836 lignes de ratings, 9 742 films, 0 % de lignes écartées sur ce jeu de données (il est déjà propre).

⚠️ **Bug rencontré et corrigé** : certains titres dans `movies.csv` n'ont pas d'année entre parenthèses à la fin. L'extraction de `release_year` plantait alors avec `CAST_INVALID_INPUT`. Corrigé en testant si l'extraction est vide avant de caster en entier (voir le code, fonction `ingest_movies`).

**Étape 2 — Analyses et optimisation (silver → gold) :**
```powershell
python src/02_analyses.py
```
Donne les 3 analyses (films les mieux notés, popularité par genre, top 3 par genre) et la comparaison broadcast : **2.961 s sans broadcast → 1.255 s avec broadcast** (-58 %).

Pour observer la Spark UI avant que la session ne se ferme, le script attend une touche avant de quitter (ligne `input(...)` juste avant `spark.stop()`). Pendant cette pause, va sur **http://localhost:4040** :
- Onglet **"SQL / DataFrame"** (pas "Jobs" — avec AQE activé par défaut, l'onglet Jobs éclate l'exécution en plein de petits jobs peu lisibles). Cherche la requête correspondant à la jointure sans broadcast (`count at...`), clique sur **"+details"** pour voir le plan visuel avec les boîtes `Exchange`.
- Compare avec la requête suivante (avec broadcast) : `BroadcastExchange` à la place, pas de `Sort`.

**Étape 3 — Exploration (AQE et partitions) :**
```powershell
python src/03_exploration_aqe.py
```
Durée : ~1-2 minutes (relance Spark 8 fois). Résultat obtenu :

| AQE | Partitions | Temps (s) |
|---|---|---|
| False | 4 | 10.991 |
| False | 8 | 2.525 |
| False | 50 | 1.231 |
| False | 200 | 2.224 |
| True | 4 | 0.833 |
| True | 8 | 0.661 |
| True | 50 | 1.039 |
| True | 200 | 2.089 |

Sans AQE, le réglage du nombre de partitions a un fort impact (facteur 9x entre le meilleur et le pire réglage). Avec AQE, les temps sont globalement meilleurs et plus stables.

*(Le script `03_exploration_udf.py` existe aussi si vous voulez comparer UDF / pandas_udf / fonction native, mais n'a pas été retenu comme piste finale pour ce projet.)*

## Ce qu'on a récupéré pour le rapport

1. Les chiffres du terminal (lignes brutes/après nettoyage, temps avant/après broadcast).
2. Le fichier `outputs/gold/optimisation_mesure.txt` et `outputs/exploration/aqe_partitions_mesure.txt`.
3. Captures d'écran de l'onglet **SQL / DataFrame** de http://localhost:4040 (3 images : Scan parquet → HashAggregate/Exchange → AdaptiveSparkPlan), insérées dans `rapport.md`.
4. Les CSV dans `outputs/gold/` pour les extraits collés dans le rapport.

## Structure des fichiers

```
.
├── env/                          # environnement virtuel Python (non versionné)
├── data/
│   ├── download.sh               # script Bash (non utilisé sur Windows, voir plus haut)
│   └── ml-latest-small/          # données téléchargées (ratings.csv, movies.csv, etc.)
├── src/
│   ├── 01_ingestion.py           # bronze -> silver
│   ├── 02_analyses.py            # silver -> gold (3 analyses + broadcast)
│   ├── 03_exploration_aqe.py     # exploration retenue : AQE et partitions
│   └── 03_exploration_udf.py     # exploration alternative : UDF vs pandas_udf vs natif
├── outputs/
│   ├── silver/                   # Parquet nettoyé
│   ├── gold/                     # résultats des analyses
│   └── exploration/              # mesures de l'exploration
├── 1.png, 2.png, 3.png           # captures Spark UI utilisées dans le rapport
└── rapport.md                    # rapport final rempli
```

## Notes pour la suite (si on a plus de temps / bonus)

- Tester sur `ml-25m` pour voir si les écarts de performance (broadcast, AQE) se creusent à plus grande échelle.
- La piste UDF vs natif (`03_exploration_udf.py`) reste disponible si on veut une deuxième exploration pour le bonus.