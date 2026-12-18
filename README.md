# UrgenceNet.ma — Pipeline Big Data (Jalons 1 et 2)

Projet académique de Big Data pour un réseau hospitalier fictif (EMSI, Honoris United Universities).

**Binôme :** Yassine El Khantour et Bakr Zakani.

Le projet suit un même historique d'urgences hospitalières à travers toute la chaîne Spark :

| Jalon | Partie | Contenu |
|---|---|---|
| 1 | 1 | Cluster Spark Standalone, Kafka KRaft et MinIO avec Docker Compose |
| 1 | 2 | Analyse batch avec les RDD (SparkCore) |
| 1 | 3 | Spark SQL et DataFrames, export Parquet Silver |
| 2 | 4 | Structured Streaming depuis Kafka : sinks, modes de sortie, watermark |
| 2 | 5 | Pipeline de production médaillon Bronze → Silver → Gold Delta, reprise exactly-once |
| 2 | 6 | Analyse de graphes avec GraphFrames (PySpark) et GraphX (Scala) |

Le rapport complet des deux jalons est dans [`rapport/Rapport_UrgenceNet_Jalons_1_2.pdf`](rapport/Rapport_UrgenceNet_Jalons_1_2.pdf), avec sa version Word [`rapport/Rapport_UrgenceNet_Jalons_1_2_v2.docx`](rapport/Rapport_UrgenceNet_Jalons_1_2_v2.docx).

## Prérequis et fichiers du dépôt

Utiliser Docker Desktop démarré avec les conteneurs Linux, Docker Compose v2 et un terminal PowerShell ouvert à la racine du dépôt. Le premier lancement télécharge les images Docker, puis les dépendances Maven (S3A, Kafka, Delta, GraphFrames) au premier usage ; elles sont gardées dans le volume `ivy-cache`. Java, Scala et Python sont fournis par les conteneurs.

| Fichier ou dossier | Rôle |
|---|---|
| `docker-compose.yml` | Kafka KRaft, Spark Master, deux Workers (1 cœur, 1 Go chacun), MinIO et JupyterLab |
| `Dockerfile.jupyter` | Image JupyterLab basée sur Spark, avec un dossier personnel accessible à l'utilisateur `spark` |
| `notebooks/producer.py` | Générateur de l'historique et du référentiel (`--mode file`) et producteur Kafka (`--mode kafka`) |
| `notebooks/01_cluster_check.ipynb` | Partie 1 : vérification du cluster |
| `notebooks/02_batch_rdd.ipynb` | Partie 2 : analyse batch avec les RDD |
| `notebooks/03_batch_dataframe_sql.ipynb` | Partie 3 : DataFrame et SQL, nettoyage et export Silver |
| `notebooks/04_streaming_kafka.ipynb` | Partie 4 : Structured Streaming depuis Kafka |
| `notebooks/05_pipeline_production.ipynb` | Partie 5 : pipeline médaillon et preuve de reprise |
| `notebooks/06_graphframes.ipynb` | Partie 6 : modèle de graphe, motifs, degrés, PageRank, anomalies (GraphFrames) |
| `graphx/GraphXTransfers.scala`, `graphx/run_graphx.sh` | Partie 6 : traitement GraphX en Scala lancé par `spark-shell` |
| `notebooks/07_comparaison_visualisation.ipynb` | Partie 6 : comparaison GraphFrames / GraphX et visualisation |
| `notebooks/executions/` | Copies exécutées des notebooks 04 à 07, avec leurs sorties réelles |
| `notebooks/figures/` | Figure produite par le notebook 07 |
| `notebooks/data/` | Historique généré (`urgences_history.jsonl`) et référentiel (`facilities.json`) |
| `rapport/` | Rapport final (PDF, Word), ses sources HTML, ses images et les scripts de génération et de capture |

Configuration du projet — Spark **3.5.7**, Scala **2.12**, Java **17**, Python **3.10**, JupyterLab **4.4.10**, Kafka **3.9.1**, MinIO Community `dappros/minio:RELEASE.2025-09-07T16-13-09Z`, Delta Lake **3.3.2**, GraphFrames **0.8.4**. Le connecteur `org.apache.hadoop:hadoop-aws:3.3.4` correspond à Hadoop 3.3.4. Si l'image Spark change, vérifier le JAR `hadoop-client-api` avant de modifier la dépendance.

| Interface | Adresse |
|---|---|
| JupyterLab | <http://localhost:8888/lab> |
| Spark Master UI | <http://localhost:8081> |
| Spark UI de l'application active | <http://localhost:4040> |
| Console MinIO | <http://localhost:9001> |

Les ports ne sont publiés que sur `127.0.0.1`. Les identifiants MinIO du Compose (`urgenceadmin` / `urgence-local-2026`) sont des valeurs de démonstration locales, à ne pas réutiliser ailleurs.

> **Ressources.** Le cluster ne dispose que de deux cœurs. Arrêter le kernel d'un notebook avant d'ouvrir le suivant, sinon la nouvelle application Spark attend des ressources.

# Jalon 1

## Partie 1 — Démarrer et vérifier le cluster

Dans PowerShell, depuis la racine du dépôt :

```powershell
docker compose version
docker compose -f .\docker-compose.yml config --quiet
docker compose -f .\docker-compose.yml up -d --build
docker compose -f .\docker-compose.yml ps -a
```

Les six services doivent être `Up`. Ouvrir [Spark Master](http://localhost:8081) et vérifier que les deux Workers sont `ALIVE`. Prendre une capture pour le rapport.

Créer puis décrire le topic Kafka :

```powershell
docker compose -f .\docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic urgences --partitions 3 --replication-factor 1
docker compose -f .\docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic urgences
```

La sortie doit indiquer `PartitionCount: 3`. Le facteur de réplication vaut 1 pour le broker local.

Ouvrir [MinIO](http://localhost:9001), se connecter avec les identifiants locaux configurés dans le service `minio`, puis cliquer sur **Create Bucket** et créer **`lake`** s’il n’existe pas. Le guide utilise l’utilisateur `urgenceadmin` et le mot de passe de démonstration `urgence-local-2026`.

Ouvrir [JupyterLab](http://localhost:8888/lab). Le Compose le lance sans jeton ; le port n'est publié que sur `127.0.0.1`. Exécuter toutes les cellules de `01_cluster_check.ipynb` de haut en bas. La SparkSession doit afficher `spark://spark-master:7077` comme Master, Spark `3.5.7` et la somme **5050** pour le RDD de deux partitions. Sauvegarder, puis arrêter le kernel du notebook avant d’ouvrir la partie 2 pour libérer les cœurs des Workers.

## Partie 2 — Générer puis analyser l’historique avec les RDD

Dans PowerShell :

```powershell
docker compose -f .\docker-compose.yml exec jupyter python3 /workspace/producer.py --mode file --n 50000
Get-ChildItem .\notebooks\data
```

Le générateur du projet produit **50 000 événements**, **12 250 passages distincts**, **1 000 lignes dupliquées** et un référentiel de **40 établissements**.

Dans le navigateur d’objets de MinIO, ouvrir `lake`, créer le chemin `bronze/history/` et y téléverser `notebooks/data/urgences_history.jsonl`. Vérifier la destination exacte :

```text
s3a://lake/bronze/history/urgences_history.jsonl
```

Dans JupyterLab, ouvrir `02_batch_rdd.ipynb` et exécuter ses cellules dans l’ordre. La première cellule charge le connecteur S3A et utilise l’API MinIO à `minio:9000` sur le réseau Docker. Les identifiants du notebook doivent correspondre à ceux du Compose. La lecture via `sc.textFile()` doit retrouver **50 000 lignes**.

Vérifier le tableau du nombre de prises en charge et du délai moyen pour les quatre villes, les cinq niveaux de priorité et le top 5 des établissements. Les calculs utilisent l’historique brut, doublons inclus. Dans le lineage, repérer `ShuffledRDD` pour expliquer le shuffle de `reduceByKey`.

Avant d’arrêter le kernel, ouvrir [Spark UI → Jobs](http://localhost:4040/jobs/), sélectionner le job de l’agrégation par ville, capturer son DAG et relever le nombre de stages indiqué dans l’interface. Sauvegarder puis arrêter le kernel.

## Partie 3 — Exécuter Spark SQL et produire le Parquet Silver

Dans MinIO, créer le chemin `bronze/reference/` dans le bucket `lake`. Y téléverser `notebooks/data/facilities.json`. Le notebook attend le chemin suivant :

```text
s3a://lake/bronze/reference/facilities.json
```

Ouvrir `03_batch_dataframe_sql.ipynb` et exécuter ses cellules dans l’ordre. Le fichier du générateur contient un objet JSON par ligne. Si le référentiel fourni est un tableau JSON, activer l’option `multiLine` sur la lecture du référentiel.

| Vérification | Résultat attendu avec les données du projet |
|---|---|
| Lecture avec des schémas explicites | 50 000 événements et 40 établissements |
| Agrégation par ville | Résultats identiques en RDD, DataFrame et SQL pour le même historique brut |
| Jointure par établissement | Prises en charge et attente moyenne par ville et type, plan physique `BroadcastHashJoin` |
| UDF `wait_band` et expression `when` | 0 différence entre les catégories |
| Dédoublonnage par `visit_id` et `status` | 50 000 → 49 000 lignes |
| Auto-jointure entre arrivée et prise en charge | 12 250 délais contrôlés, 0 incohérence |
| Relecture Parquet | 49 000 lignes réparties dans quatre partitions `city=...` |

Le notebook écrit dans `s3a://lake/silver/urgences_history/`. Relancer la cellule d’écriture remplace cette sortie Silver. Vérifier la présence des quatre partitions dans MinIO. Conserver les captures du DAG et des stages de la jointure, ainsi que la sortie `explain(True)`. Relever les temps réellement mesurés pour le calcul RDD et DataFrame sur le même historique brut.

# Jalon 2

## Partie 4 — Structured Streaming depuis Kafka

Lancer le producteur Kafka dans un premier terminal. Il rejoue l'historique à 20 événements par seconde ; environ 5 % des événements arrivent avec 1 à 15 minutes de retard et environ 2 % sont des doublons.

```powershell
docker compose -f .\docker-compose.yml exec jupyter python3 /workspace/producer.py --mode kafka --rate 20
```

Dans JupyterLab, exécuter `04_streaming_kafka.ipynb` dans l'ordre. Le notebook démarre cinq requêtes : un sink console brut, la couche Bronze JSON avec son checkpoint, un comptage par ville et priorité en mode `complete`, des fenêtres de 10 minutes avec un watermark de 10 minutes en mode `append`, et un journal des événements en retard (`foreachBatch`). Il compare ensuite les retards acceptés et écartés par le watermark.

Pendant l'exécution, la Spark UI (<http://localhost:4040>) montre les jobs de chaque micro-batch. Arrêter les requêtes et le kernel à la fin du notebook.

## Partie 5 — Pipeline de production Spark-Kafka

Avec le producteur toujours actif, exécuter `05_pipeline_production.ipynb`. Le pipeline fait tourner cinq requêtes, chacune avec son propre checkpoint sous `checkpoints/` :

| Requête | Sortie |
|---|---|
| `bronze_urgences_raw` | `bronze/urgences_raw/` (JSON brut + partition, offset, horodatage Kafka) |
| `silver_urgences_clean` | `silver/urgences_clean/` (Parquet ; watermark, `dropDuplicatesWithinWatermark`, jointure broadcast avec le référentiel) |
| `gold_kpi_facility_10min` | `gold/kpi_facility_10min/` (Delta, fenêtre tumbling 10 min) |
| `gold_priorite_sliding` | `gold/priority_rate_sliding/` (Delta, fenêtre glissante 10 min / 5 min) |
| `gold_sessions_triage` | `gold/desk_sessions/` (Delta, session window de 5 min) |

Le notebook arrête ensuite le pipeline, attend deux minutes pendant que le producteur continue, puis redémarre avec les mêmes checkpoints. Il vérifie qu'aucun message n'est perdu ni écrit deux fois : offsets Bronze contigus et uniques, aucun doublon dans Silver et Gold, historique Delta (`DESCRIBE HISTORY`).

Pour faire l'essai sans toucher aux données de travail, les variables d'environnement `URGENCENET_LAKE` (par défaut `s3a://lake`) et `URGENCENET_TOPIC` (par défaut `urgences`) redirigent le notebook vers un autre bucket et un autre topic. L'exécution du rapport a utilisé `s3a://lake-test3` et le topic `urgences_test3`.

Comparer avec un consommateur Kafka classique, qui valide ses offsets dans le broker (Structured Streaming, lui, garde ses offsets dans le checkpoint) :

```powershell
docker compose -f .\docker-compose.yml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
docker compose -f .\docker-compose.yml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
```

## Partie 6 — Analyse de graphes avec GraphFrames et GraphX

Prérequis : la sortie Silver de la Partie 3 (`s3a://lake/silver/urgences_history/`) et le référentiel `s3a://lake/bronze/reference/facilities.json`.

1. Exécuter `06_graphframes.ipynb`. Le notebook construit le graphe patients / établissements / services (arêtes `ADMITTED_AT`, `TREATED_IN`, `HAS_DEPARTMENT`, `TRANSFERRED_TO`), cherche des motifs avec `find()`, calcule degrés, composantes connexes et PageRank par groupe hospitalier, puis applique les règles d'alerte R1 à R4, C1 et C2 avec des cas témoins injectés. Les résultats sont écrits sous `s3a://lake/gold/graph_analysis/`, avec un checkpoint sous `s3a://lake/checkpoints/graphframes/`. Arrêter le kernel à la fin.
2. Lancer le traitement GraphX en Scala :

   ```powershell
   docker compose -f .\docker-compose.yml exec jupyter sh /graphx/run_graphx.sh
   ```

   Le script relit le modèle de graphe exporté par le notebook 06, calcule degrés, composantes connexes et PageRank (standard et pondéré) par groupe, puis écrit `graphx_facility_metrics`, `graphx_graph_counts`, `graphx_timings` et `graphx_vertex_ids` sous `gold/graph_analysis/`.
3. Exécuter `07_comparaison_visualisation.ipynb`. Il compare les résultats des deux API sur les mêmes sous-graphes (écarts de degrés, écart de PageRank, corrélation de Spearman, temps mesurés) et produit `notebooks/figures/graphe_transferts_par_groupe.png`.

Vérifier les exports dans MinIO :

```powershell
docker compose -f .\docker-compose.yml exec minio mc ls local/lake/gold/graph_analysis/
```

Résultats de l'exécution du rapport : 0 écart de degrés entre GraphFrames et GraphX, écart maximal de PageRank pondéré nul à 4 décimales, corrélation de rang de Spearman 1,0, et les 6 cas témoins détectés.

## Rapport

Le dossier `rapport/source/` contient le source HTML du rapport (`src.html`), ses images et les outils de génération :

- `tools/build.py` assemble le HTML (numérotation, table des matières, listes des figures et des tableaux) et l'imprime en PDF avec Chrome via `tools/pdfprint.js` (Puppeteer) ; `tools/dests.py` relève les numéros de page pour la table des matières.
- `tools/make_docx.js` produit la version Word à partir du même HTML.
- `tools/captures/` contient les scripts qui ont pris les captures réelles : `jlab_shot.js` pour JupyterLab, `capwin.ps1` et `t_*.ps1` pour les consoles PowerShell.

## Dépannage

| Symptôme | Vérification |
|---|---|
| Conflit de nom de conteneur | Vérifier les lignes `container_name:` dans la configuration effective avec `docker compose -f .\docker-compose.yml config`. Le nom du service `spark-master` suffit pour le réseau interne. |
| MinIO affiche `pull access denied` | Vérifier la référence MinIO dans le Compose, puis tester `docker compose -f .\docker-compose.yml pull minio`. |
| Jupyter affiche `Permission denied: '/nonexistent'` | Vérifier que le Dockerfile crée `/home/spark` avec `spark` comme propriétaire et définit `HOME=/home/spark`. Recréer Jupyter avec `docker compose -f .\docker-compose.yml up -d --build --no-deps jupyter`. |
| Spark attend des ressources ou perd un Worker | Vérifier les deux Workers dans Spark Master et arrêter les kernels des notebooks précédents. Consulter les logs des Workers si l’un d’eux est absent. |
| Spark signale `Input path does not exist` | Vérifier le nom de l’objet et son chemin dans le bucket `lake`. |
| `SparkContext` ne reconnaît pas `clearJobGroup()` | Effacer le groupe avec `sc.setLocalProperty(..., None)` pour les clés `spark.jobGroup.id`, `spark.job.description` et `spark.job.interruptOnCancel`. |
| Une requête streaming reste en `batch falling behind` | Normal sur deux cœurs avec cinq requêtes ; vérifier qu'aucun autre kernel n'occupe les Workers. |
| GraphX ou GraphFrames échoue par manque de mémoire | Arrêter tous les kernels avant `run_graphx.sh` ; les deux traitements matérialisent leurs résultats intermédiaires par checkpoint pour couper la lignée. |

Afficher les logs Jupyter ou arrêter les services depuis PowerShell :

```powershell
docker compose -f .\docker-compose.yml logs --tail 60 jupyter
docker compose -f .\docker-compose.yml stop
```

Relancer les services avec `docker compose -f .\docker-compose.yml up -d`. Les données MinIO sont stockées dans le volume nommé `minio-data`.
