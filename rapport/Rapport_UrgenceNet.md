# Projet Écosystème Big Data 2 — UrgenceNet.ma

**Pipeline Big Data pour un réseau hospitalier : analyse des passages aux urgences et des transferts entre établissements avec Apache Spark, Kafka, GraphX et GraphFrames**

| | |
|---|---|
| **Binôme** | Yassine El Khantour — Bakr Zakani |
| **Filière** | 5ème année EMSI |
| **Année universitaire** | 2026–2027 |
| **Jalons** | Jalon 1 (Parties 1–3) : 29/11/2026 — Jalon 2 (Parties 4–6) : 20/12/2026 |

> **Avertissement.** Les données sont entièrement synthétiques ; les identifiants patients sont des pseudonymes. Les résultats relèvent d'une analyse pédagogique de l'activité et ne constituent pas des recommandations médicales.

> **Note de rédaction (à retirer avant le rendu).** Les valeurs entre crochets `[À COMPLÉTER : …]` correspondent à des mesures qui doivent être relevées lors de l'exécution finale des notebooks 05, 06, 07 et du script GraphX. Elles n'ont pas été inventées : toutes les autres valeurs chiffrées proviennent d'exécutions réelles.

---

## Table des matières

1. Introduction et architecture
2. Partie 1 — Cluster et positionnement de Spark
3. Partie 2 — Traitement batch avec SparkCore (RDD)
4. Partie 3 — Spark SQL et DataFrames
5. Partie 4 — Structured Streaming depuis Kafka
6. Partie 5 — Pipeline de production Spark-Kafka
7. Partie 6 — Analyse de graphes avec GraphFrames et GraphX
8. Limites et perspectives
9. Annexes : versions, lancement, captures

---

## 1. Introduction et architecture

### 1.1 Contexte

UrgenceNet.ma est un réseau hospitalier fictif de **40 établissements** (CHU, hôpitaux régionaux, cliniques, centres de santé) répartis sur quatre villes et trois groupes hospitaliers :

| Groupe hospitalier | Villes | Établissements |
|---|---|---|
| GHT-Atlantique | Casablanca, Rabat | 20 (F-001 à F-020) |
| GHT-Sud | Marrakech | 10 (F-021 à F-030) |
| GHT-Nord | Tanger | 10 (F-031 à F-040) |

Chaque ville compte 1 CHU, 3 hôpitaux régionaux, 3 cliniques et 3 centres de santé. Un passage aux urgences suit le cycle `ARRIVED → TRIAGED → CARE_STARTED → DISCHARGED | TRANSFERRED`, chaque changement d'état étant un événement JSON publié dans Kafka.

### 1.2 Chaîne analytique

```
producer.py ──► Kafka (topic urgences, 3 partitions)
                   │
                   ▼
        Spark Structured Streaming
                   │
   ┌───────────────┼───────────────────────┐
   ▼               ▼                       ▼
 Bronze          Silver                   Gold
 JSON brut       Parquet nettoyé          Delta Lake (KPI fenêtrés)
 + partition/    + dédoublonné            + Parquet (analyse de graphes)
   offset        + enrichi
                   │
                   ▼
     GraphFrames (PySpark) / GraphX (Scala) ──► lake/gold/graph_analysis/
```

### 1.3 Organisation du Data Lake (bucket MinIO `lake`)

| Chemin | Contenu | Produit par |
|---|---|---|
| `bronze/history/` | `urgences_history.jsonl` (50 000 événements) | Partie 2 |
| `bronze/reference/` | `facilities.json` (40 établissements) | Partie 3 |
| `bronze/urgences_raw/` | messages Kafka bruts + partition/offset (JSON) | Parties 4–5 |
| `silver/urgences_history/` | historique dédoublonné, Parquet partitionné par `city` | Partie 3 |
| `silver/urgences_clean/` | flux nettoyé et enrichi, Parquet partitionné par `city`/`date` | Partie 5 |
| `gold/kpi_facility_10min/` | KPI fenêtre tumbling 10 min (Delta Lake) | Partie 5 |
| `gold/priority_rate_sliding/` | taux de cas prioritaires, fenêtre sliding (Delta) | Partie 5 |
| `gold/desk_sessions/` | sessions des postes de triage (Delta) | Partie 5 |
| `gold/graph_analysis/` | modèle du graphe, métriques, motifs, anomalies (Parquet par `hospital_group`) | Partie 6 |
| `checkpoints/` | checkpoints Structured Streaming et GraphFrames/GraphX | Parties 4–6 |

### 1.4 Organisation du dépôt

| Fichier | Rôle |
|---|---|
| `docker-compose.yml` | Kafka KRaft, Spark Master, 2 Workers, MinIO, Jupyter |
| `Dockerfile.jupyter` | image Jupyter (PySpark, kafka-python, pandas, networkx, matplotlib) |
| `notebooks/producer.py` | génération de l'historique (`--mode file`) et rejeu dans Kafka (`--mode kafka`) |
| `notebooks/01` à `03` | Jalon 1 (cluster, RDD, DataFrames/SQL) |
| `notebooks/04_streaming_kafka.ipynb` | Partie 4 |
| `notebooks/05_pipeline_production.ipynb` | Partie 5 |
| `notebooks/06_graphframes.ipynb` | Partie 6 — GraphFrames |
| `graphx/GraphXTransfers.scala`, `graphx/run_graphx.sh` | Partie 6 — GraphX en Scala |
| `notebooks/07_comparaison_visualisation.ipynb` | Partie 6 — comparaison, tableau de métriques, visualisation |

---

## 2. Partie 1 — Cluster et positionnement de Spark

### 2.1 Déploiement

L'environnement est décrit dans `docker-compose.yml` : un broker **Kafka 3.9.1 en mode KRaft** (sans ZooKeeper), un **Spark Master** et **deux Workers** (Spark 3.5.7, 1 cœur et 1 Go chacun), **MinIO** et **JupyterLab**. Le topic `urgences` est créé avec 3 partitions (facteur de réplication 1, broker unique) et le bucket `lake` dans la console MinIO.

La SparkSession lancée depuis Jupyter affiche : Spark `3.5.7`, master `spark://spark-master:7077`, `sc.defaultParallelism = 2` (2 Workers × 1 cœur).

*Capture 1 : Spark Master UI avec les 2 Workers `ALIVE`. — Capture 2 : console MinIO avec le bucket `lake`.*

### 2.2 Rôles dans notre déploiement

- **Driver** : processus Python/JVM lancé par le kernel Jupyter (conteneur `jupyter`). Il exécute le code du notebook, construit le DAG, le découpe en stages et en tâches, et collecte les résultats.
- **Cluster Manager** : le Spark Master standalone (`spark-master:7077`). Il connaît les ressources des Workers et attribue des executors à chaque application.
- **Executors** : JVM lancées sur `spark-worker-1` et `spark-worker-2` ; elles exécutent les tâches et gardent les données en cache.
- **SparkContext / SparkSession** : point d'entrée créé par le Driver ; il se connecte au Master, demande les executors et soumet les jobs.

### 2.3 Deux limites de MapReduce corrigées par Spark

1. **Écriture disque entre chaque étape.** MapReduce matérialise sur HDFS la sortie de chaque job ; un traitement itératif ou multi-étapes (parser → filtrer → agréger → joindre) devient une chaîne de jobs disque. Spark garde les résultats intermédiaires en mémoire et enchaîne les transformations dans un même DAG — c'est indispensable pour nos algorithmes de graphes itératifs (PageRank, composantes connexes) en Partie 6.
2. **Pas de traitement en continu ni d'API unifiée.** MapReduce est strictement batch. Spark offre dans un même moteur le batch (RDD, SQL), le streaming (Structured Streaming sur Kafka) et les graphes (GraphX), ce qui nous permet de réutiliser le même schéma et la même logique entre l'historique (Parties 2–3) et le flux (Parties 4–5).

---

## 3. Partie 2 — Traitement batch avec SparkCore (RDD)

### 3.1 Données

`producer.py --mode file --n 50000` génère **50 000 événements** pour **12 250 passages**, dont **1 000 doublons** injectés (≈ 2 %), et le référentiel de 40 établissements. Le fichier est copié dans `lake/bronze/history/`.

### 3.2 Traitements

| Étape | API utilisée | Nature |
|---|---|---|
| Lecture | `sc.textFile()` + `map(json.loads)` | transformations (lazy) |
| Prises en charge | `filter(status == CARE_STARTED)` | transformation |
| Nombre par ville | `map` + `reduceByKey` | transformation (shuffle) |
| Attente moyenne par ville | `reduceByKey` sur `(somme, nombre)` en un passage | transformation (shuffle) |
| Passages par priorité | `filter(TRIAGED)` + `reduceByKey` | transformation (shuffle) |
| Top 5 établissements | `takeOrdered(5, key=-count)` | **action** |
| Affichage des résultats | `collect()`, `count()` | **actions** |

*Tableau à insérer : prises en charge et délai moyen par ville ; répartition par priorité ; top 5 des établissements (sorties du notebook 02).*

### 3.3 Lineage, DAG et tolérance aux pannes

`toDebugString()` montre la chaîne `PythonRDD ← MapPartitionsRDD ← HadoopRDD` puis un `ShuffledRDD` introduit par `reduceByKey`. Dans Spark UI, le job d'agrégation par ville comporte **2 stages** : le premier lit, parse, filtre et pré-agrège localement (combiner côté map) ; le second lit les blocs de shuffle et termine la réduction.

**Shuffle.** `reduceByKey` doit regrouper toutes les valeurs d'une même ville sur une même partition : les données sont repartitionnées par hachage de la clé et échangées sur le réseau entre executors, ce qui crée la frontière de stage.

**Tolérance aux pannes.** Un RDD ne stocke pas ses données mais la recette pour les recalculer (son lineage). Si un executor disparaît, Spark recalcule uniquement les partitions perdues en rejouant les transformations depuis la source (fichier dans MinIO) ou depuis les fichiers de shuffle encore disponibles.

*Capture 3 : DAG et stages du job d'agrégation dans Spark UI.*

---

## 4. Partie 3 — Spark SQL et DataFrames

### 4.1 Résultats

| Vérification | Résultat obtenu |
|---|---|
| Lecture avec schémas explicites (`StructType`) | 50 000 événements, 40 établissements |
| Attente moyenne par ville : RDD / DataFrame / SQL | résultats identiques (assertion vérifiée) |
| Jointure événements × établissements | plan physique `BroadcastHashJoin` |
| UDF `wait_band` vs `when/otherwise` | 0 différence |
| `dropDuplicates(['visit_id','status'])` | 50 000 → 49 000 lignes (1 000 doublons supprimés) |
| Auto-jointure ARRIVED / CARE_STARTED | 12 250 délais recalculés, 0 incohérence avec `wait_minutes` |
| Écriture Silver | 49 000 lignes, 4 partitions `city=…` dans `silver/urgences_history/` |

### 4.2 UDF vs expression native

L'UDF Python oblige Spark à sérialiser chaque ligne vers un processus Python, à exécuter la fonction puis à renvoyer le résultat : c'est une boîte noire pour Catalyst. L'expression `when/otherwise` reste dans la JVM : Catalyst l'optimise et Tungsten génère du code compilé (*whole-stage codegen*). Dans `explain()`, l'UDF apparaît comme un nœud `BatchEvalPython`, absent de la version native.

### 4.3 Lecture de `explain(True)`

- **Plan logique analysé** : `Join LeftOuter` entre la relation des événements filtrée sur `CARE_STARTED` et la projection du référentiel.
- **Plan optimisé par Catalyst** : le filtre `status = 'CARE_STARTED'` est poussé au plus près de la source (*predicate pushdown*), les colonnes inutiles sont élaguées (*column pruning*) et l'indication `broadcast` est retenue.
- **Plan physique** : `BroadcastHashJoin` — le référentiel (40 lignes) est diffusé à chaque executor, ce qui évite le shuffle d'un `SortMergeJoin`.

*Annexe : sortie complète de `explain(True)`.*

### 4.4 RDD, DataFrame et Dataset

| Critère | RDD | DataFrame | Dataset (Scala) |
|---|---|---|---|
| Typage | objets Python/Java, non structuré | schéma connu à l'exécution | typé à la compilation |
| Optimisation | aucune (le code est opaque) | Catalyst + Tungsten | Catalyst + Tungsten (encodeurs) |
| Coût en PySpark | sérialisation Python ↔ JVM | exécution dans la JVM | non disponible en Python |

Mesure sur le même historique (3 essais, médiane) : RDD `[À COMPLÉTER : s]` contre DataFrame `[À COMPLÉTER : s]`. Le DataFrame est plus rapide car il lit le JSON avec un schéma connu, filtre et agrège dans la JVM sans passer par Python.

---

## 5. Partie 4 — Structured Streaming depuis Kafka

### 5.1 Producteur

`producer.py --mode kafka --rate 20` rejoue l'historique dans le topic `urgences` à 20 événements/s, avec la clé `visit_id` (tous les événements d'un passage vont dans la même partition), un producteur idempotent (`acks=all`) et, conformément au cahier des charges :

- **≈ 5 % d'événements en retard** : retenus puis réémis avec 1 à 15 minutes de retard en temps d'événement (tablette de triage hors réseau) ; chaque retard est journalisé (`[RETARD] V-… émis avec 15 min de retard`) ;
- **≈ 2 % de doublons** (déjà présents dans l'historique).

L'historique couvrant 7 jours, le rejeu à 20 évts/s fait avancer le temps d'événement d'environ 4 minutes par seconde réelle.

### 5.2 Requêtes

| Requête | Traitement | Sink | Mode |
|---|---|---|---|
| `p4_console_brut` | `from_json` avec le schéma de la Partie 3 | console | append |
| `bronze_urgences_raw` | message brut + partition + offset | `bronze/urgences_raw/` (JSON) + checkpoint dédié | append |
| `p4_priorite_ville` | TRIAGED → `groupBy(city, priority)` | console | complete |
| `p4_fenetres_watermark` | watermark 10 min, fenêtre 10 min par ville | console | append |
| `p4_journal_retards` | `foreachBatch` : retard de chaque événement | mémoire | append |

### 5.3 Résultats observés

Le sink console affiche des micro-batches successifs (batch 0, 1, 2, …) avec les colonnes `visit_id`, `city`, `status`, `event_time`, `partition`, `offset`.

Extrait du sink `complete` (nombre de passages TRIAGED par ville et par priorité, micro-batch 8) :

| Ville | P1 | P2 | P3 | P4 | P5 |
|---|---|---|---|---|---|
| Casablanca | 135 | 127 | 123 | 120 | 109 |
| Marrakech | 118 | 130 | 117 | 139 | 138 |
| Rabat | 129 | 130 | 128 | 133 | 128 |
| Tanger | 124 | 116 | 117 | 117 | 130 |

Couche Bronze après cette exécution : **9 751 messages**, offsets contigus par partition (partition 0 : 0–3350, partition 1 : 0–3251, partition 2 : 0–3147).

*Captures 4–5 : sink console sur plusieurs micro-batches ; fichiers JSON dans `bronze/urgences_raw/`.*

### 5.4 Watermark : que devient un événement en retard de 15 minutes ?

Le watermark vaut **max(event_time) déjà vu − 10 minutes** et n'est recalculé qu'**entre deux micro-batches**. Pour une agrégation fenêtrée, Spark n'écarte pas une ligne parce que son `event_time` est sous le watermark, mais parce que **sa fenêtre est déjà close** (fin de fenêtre ≤ watermark) : la fenêtre a été émise en mode `append`, son état supprimé, et elle n'est pas rouverte.

Répartition mesurée par le journal des retards sur une exécution de 3 minutes :

| Retard à l'arrivée | Accepté (fenêtre ouverte) | Écarté (fenêtre close) |
|---|---|---|
| 1–5 min | 39 | 0 |
| 5–10 min | 39 | 0 |
| 10–13 min | 22 | 1 |
| 13–15 min | 21 | 0 |

**Exemple tiré des logs.** `V-0009919 DISCHARGED`, `event_time = 17:30:33`, reçu alors que le plus grand `event_time` vu était 17:44:21 (**13,8 min de retard**). Le watermark du batch était 17:29:01 : l'événement est bien antérieur au « max − 10 min », mais sa fenêtre [17:30, 17:40) se termine après le watermark, elle est encore ouverte : il est **accepté**. Le même événement serait **écarté** si sa fenêtre s'était terminée avant le watermark, par exemple un événement de 17:22 arrivé quand le watermark dépasse 17:30.

**Conclusion.** Avec une fenêtre de 10 min et un watermark de 10 min, la tolérance effective varie de 10 à 20 minutes selon la position de l'événement dans sa fenêtre. Un retard de 15 minutes est donc souvent encore pris en compte, mais pas garanti. Le message reste toujours conservé dans la couche Bronze : seul l'opérateur avec état l'ignore. En mode `complete`, le watermark n'a aucun effet, car Spark doit garder tout l'état pour réécrire la table complète.

### 5.5 Questions théoriques

- **Source → transformation → sink.** Le topic est vu comme une **table d'entrée infinie** à laquelle chaque message ajoute une ligne. La requête s'écrit comme une requête batch sur cette table ; Spark l'exécute de façon incrémentale et met à jour la table résultat, écrite dans le sink.
- **Micro-batch vs continu.** `trigger(processingTime="10 seconds")` lance un petit job batch à intervalle fixe : latence de l'ordre de la seconde, toutes les opérations disponibles (agrégations, jointures, watermark) et exactly-once. `trigger(continuous="1 second")` utilise des tâches longues qui traitent chaque enregistrement à son arrivée (latence de quelques millisecondes), mais ne supporte que des projections et des filtres et n'offre que l'at-least-once.
- **Modes de sortie.** `append` : seules les nouvelles lignes définitives (watermark obligatoire avec agrégation) ; `update` : seules les lignes modifiées depuis le dernier batch ; `complete` : toute la table résultat à chaque batch (agrégations uniquement).

---

## 6. Partie 5 — Pipeline de production Spark-Kafka

### 6.1 Architecture du pipeline

| Requête | Traitement | Sink | Checkpoint |
|---|---|---|---|
| `bronze_urgences_raw` | messages bruts (reprise de la Partie 4) | `bronze/urgences_raw/` JSON | `checkpoints/bronze_urgences_raw/` |
| `silver_urgences_clean` | watermark + dédoublonnage + jointure stream-static + `wait_band` | `silver/urgences_clean/` Parquet (`city`, `date`) | `checkpoints/silver_urgences_clean/` |
| `gold_kpi_facility_10min` | fenêtre tumbling 10 min | `gold/kpi_facility_10min/` Delta | `checkpoints/gold_kpi_facility_10min/` |
| `gold_priorite_sliding` | fenêtre sliding 10 min / 5 min | `gold/priority_rate_sliding/` Delta | `checkpoints/gold_priority_rate_sliding/` |
| `gold_sessions_triage` | `session_window` 5 min par `desk_id` | `gold/desk_sessions/` Delta | `checkpoints/gold_desk_sessions/` |

### 6.2 Nettoyage, dédoublonnage et enrichissement

- **Dédoublonnage** : `withWatermark("event_time", "10 minutes").dropDuplicatesWithinWatermark(["visit_id", "status"])` (Spark ≥ 3.5). L'état d'une clé est purgé dès que le watermark est dépassé, ce qui borne la mémoire. Le `dropDuplicates` classique imposerait d'ajouter `event_time` à la clé pour pouvoir purger l'état.
- **Jointure stream-static** avec `facilities` (broadcast) : ajout de `facility_type`, `hospital_group` et `facility_name`.
- **`wait_band`** calculé avec `when/otherwise` (version native retenue en Partie 3) ; colonne `date` dérivée de `event_time` pour le partitionnement.

### 6.3 Fenêtrage

| Fenêtre | Clé | Indicateurs |
|---|---|---|
| Tumbling 10 min | établissement, ville, groupe | `nb_passages` (ARRIVED), `attente_moyenne_min` (CARE_STARTED) |
| Sliding 10 min / 5 min | établissement, ville, groupe | `nb_tries`, `nb_prioritaires` (priorité ≤ 2), `taux_prioritaires` |
| Session (inactivité 5 min) | `desk_id`, ville | `nb_tries`, durée de session, durée d'activité |

Les trois agrégations sont en mode `append` : une fenêtre n'est écrite qu'une fois close par le watermark, donc chaque ligne Gold est définitive et n'est jamais réécrite.

### 6.4 Gold en Delta Lake

La table `gold/kpi_facility_10min/` est relue en batch (`spark.read.format("delta")`) : `[À COMPLÉTER : nombre de fenêtres]` lignes. `DESCRIBE HISTORY` montre une version par micro-batch validé, avec l'opération `STREAMING UPDATE`, le mode `Append`, l'identifiant de requête et le numéro d'epoch dans `operationParameters`.

*Captures 6–7 : extrait de la table Gold ; résultat de `DESCRIBE HISTORY`.*

### 6.5 Offsets, checkpoints et consumer groups

**Protocole.** Pipeline arrêté (`query.stop()`), producteur laissé en marche 2 minutes, puis redémarrage avec les mêmes checkpoints.

- Le fichier `checkpoints/bronze_urgences_raw/offsets/<N>` contient, après une ligne de version et les métadonnées de batch, la position Kafka par partition, par exemple `{"urgences":{"0":…,"1":…,"2":…}}`.
- Au redémarrage, le `startOffset` du premier micro-batch est **exactement** égal aux offsets du dernier checkpoint : `[À COMPLÉTER : offsets avant arrêt / startOffset après redémarrage]`.
- Messages produits pendant l'arrêt : `[À COMPLÉTER]`, tous relus au premier batch.

**Comparaison avec `kafka-consumer-groups.sh --describe`.** Structured Streaming lit Kafka en mode `assign` et ne valide **aucun offset dans Kafka** : son groupe n'apparaît pas dans `--list`, la position vit uniquement dans le checkpoint. À titre de contraste, un consommateur Kafka classique (`kafka-console-consumer.sh --group urgencenet-console-demo --max-messages 500`) valide ses offsets dans le broker :

```
GROUP                    TOPIC          PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
urgencenet-console-demo  urgences_test  2          500             8818            8318
urgencenet-console-demo  urgences_test  1          0               8555            8555
urgencenet-console-demo  urgences_test  0          0               9071            9071
```

*(Sortie relevée sur le topic d'essai `urgences_test`.)*

### 6.6 Preuve de reprise sans perte ni doublon

| Contrôle | Avant arrêt | Après redémarrage |
|---|---|---|
| Messages Bronze | `[À COMPLÉTER]` | `[À COMPLÉTER]` |
| Lignes Silver | `[À COMPLÉTER]` | `[À COMPLÉTER]` |
| Fenêtres Gold | `[À COMPLÉTER]` | `[À COMPLÉTER]` |
| Offsets Bronze contigus par partition (pas de perte) | — | `[À COMPLÉTER : oui/non]` |
| Offsets Bronze uniques (pas de doublon) | — | `[À COMPLÉTER : oui/non]` |
| Clés `(visit_id, status)` en double dans Silver | — | `[À COMPLÉTER : 0 attendu]` |

### 6.7 Garantie exactly-once

1. **Source rejouable** : Kafka conserve les messages ; Spark peut relire précisément une plage d'offsets.
2. **Checkpoint (write-ahead log)** : avant chaque micro-batch, Spark écrit dans `offsets/N` la plage qu'il va traiter, puis `commits/N` une fois le sink terminé. Après un arrêt ou une panne, le batch `N` non validé est rejoué avec exactement les mêmes offsets, et l'état (dédoublonnage, fenêtres) est restauré depuis `state/`.
3. **Sink idempotent ou transactionnel** : le sink fichier (Parquet/JSON) n'expose que les fichiers listés dans `_spark_metadata/N`, donc un batch rejoué ne crée pas de doublon visible. Delta Lake valide chaque batch par une transaction dans `_delta_log` en enregistrant l'identifiant de requête et le numéro de batch (`txnAppId`, `txnVersion`) : un batch déjà validé est ignoré.

Le **sink console** n'a ni journal ni transaction : un batch rejoué est réaffiché. Il n'offre qu'une garantie *at-least-once* et ne sert qu'au débogage.

---

## 7. Partie 6 — Analyse de graphes avec GraphFrames et GraphX

### 7.1 Modèle du graphe

Le graphe est construit à partir de l'historique nettoyé (`silver/urgences_history/`, 49 000 événements) et du référentiel.

**Sommets** — colonnes `id, type, label, hospital_group, city, facility_type, nb_groups`

| Type | Identifiant | `hospital_group` |
|---|---|---|
| `PATIENT` | `P-xxxxx` | groupe de la première admission (`nb_groups` = nombre de groupes fréquentés) |
| `FACILITY` | `F-xxx` | groupe de l'établissement |
| `DEPARTMENT` | `D-<groupe>-<service>` (ex. `D-GHT-Nord-Cardiologie`) | un sommet service par groupe |

Les préfixes `P-`, `F-`, `D-` excluent toute collision d'identifiants entre types (contrôle automatique : 0 préfixe incohérent attendu).

**Arêtes** — colonnes `src, dst, relationship, visit_id, patient_id, event_time, hospital_group, dst_hospital_group`

| Relation | src → dst | Source |
|---|---|---|
| `ADMITTED_AT` | patient → établissement | événements ARRIVED |
| `TREATED_IN` | patient → service | événements CARE_STARTED |
| `HAS_DEPARTMENT` | établissement → service | couples observés |
| `TRANSFERRED_TO` | établissement → établissement | événements TRANSFERRED (avec `visit_id`, `patient_id`, `event_time`) |

Volumes : `[À COMPLÉTER : sommets et arêtes par groupe et par type — notebook 06, cellule « Contrôles »]`.

### 7.2 GraphFrames (PySpark)

- Version : `graphframes:graphframes:0.8.4-spark3.5-s_2.12`, ajoutée via `spark.jars.packages` avec le dépôt `https://repos.spark-packages.org` ; le module Python est chargé depuis le JAR.
- `GraphFrame(vertices, edges)` ; contrôle : aucune arête pendante (extrémité absente des sommets).
- `sc.setCheckpointDir("s3a://lake/checkpoints/graphframes/")`, requis par `connectedComponents`.

**Contrôle des transferts entre groupes.** Les transferts inter-groupes ne sont autorisés que vers un CHU. Matrice groupe source × groupe destination × type de destination : `[À COMPLÉTER]` transferts inter-groupes, **`[À COMPLÉTER : 0 attendu]` vers un établissement non CHU**.

**Motifs (`find`)**

| Motif | Requête | Résultat |
|---|---|---|
| Chaînes A → B → C | `(a)-[e1]->(b); (b)-[e2]->(c)`, `a ≠ c` | structurelles : `[À COMPLÉTER]` ; même patient, chronologiques : `[À COMPLÉTER]` |
| Boucles A → B → A | `(a)-[e1]->(b); (b)-[e2]->(a)` | paires réciproques : `[À COMPLÉTER]` ; même patient : `[À COMPLÉTER]` |
| Patients multi-établissements | `(p)-[e1]->(f1); (p)-[e2]->(f2)`, `f1 < f2` sur `ADMITTED_AT` | `[À COMPLÉTER]` patients, vérifié par un `groupBy` indépendant |

On distingue les **motifs structurels** (l'établissement A transfère vers B, qui transfère vers C, quels que soient les patients) des **parcours patients** (même `patient_id`, transferts successifs dans le temps) ; seuls ces derniers décrivent un parcours de soins réel.

**Degrés.** Pour chaque groupe G, le sous-graphe contient les transferts émis par les établissements de G (y compris vers les CHU d'autres groupes). Un établissement est signalé « très élevé » si son degré dépasse la moyenne du groupe de plus de 2 écarts-types (`z ≥ 2`). Établissements signalés : `[À COMPLÉTER]`.

### 7.3 GraphX (Scala)

`graphx/GraphXTransfers.scala`, lancé par `docker compose exec jupyter sh /graphx/run_graphx.sh` (`spark-shell -i`, Scala 2.12.18, Spark 3.5.7) :

1. Lecture des tables `graph_model/vertices` et `graph_model/edges` exportées en Parquet par GraphFrames.
2. **VertexId numérique stable** : identifiants triés puis `zipWithIndex()` ; correspondance sauvegardée dans `graphx_vertex_ids`.
3. `Graph(verticesRDD, edgesRDD)` sur le graphe complet : décomptes par type et `connectedComponents`.
4. Pour chaque groupe hospitalier :
   - **multigraphe** des transferts (une arête par transfert) → `inDegrees`, `outDegrees` ;
   - **graphe pondéré** : `partitionBy(EdgePartition2D).groupEdges(_ + _)` (poids = nombre de transferts) → nombre de voisins distincts, degrés pondérés (`aggregateMessages`) ;
   - `connectedComponents`, `pageRank` (non pondéré) et un **PageRank pondéré** écrit avec `aggregateMessages` (chaque sommet distribue son rang proportionnellement au poids de ses arêtes sortantes, 30 itérations, probabilité de saut 0,15).
5. Export de `graphx_facility_metrics`, `graphx_graph_counts` et `graphx_timings`, partitionnés par `hospital_group`.

*Capture : sortie console du script (métriques par établissement et temps).*

### 7.4 Comparaison GraphFrames / GraphX

| Aspect | GraphFrames | GraphX |
|---|---|---|
| Langage / API | PySpark, DataFrames | Scala, RDD |
| Identifiants | chaînes (`P-…`, `F-…`) | `VertexId` de type Long (correspondance à construire) |
| Motifs | `find()` déclaratif, traduit en jointures | pas de motifs natifs |
| Arêtes multiples | conservées | conservées, ou agrégées avec `groupEdges` |
| Algorithmes | délégués en partie à GraphX | `pageRank`, `connectedComponents`, Pregel, `aggregateMessages` |
| Optimisation | Catalyst | partitionnement des arêtes, cache du graphe |

**Degrés sur le même sous-graphe** : `[À COMPLÉTER : 0 écart attendu]` écart entre `inDegrees`/`outDegrees` GraphFrames et GraphX. Les deux API comptent les arêtes du multigraphe ; GraphX vérifie en plus que les degrés du multigraphe égalent les degrés pondérés du graphe agrégé.

**PageRank** : le PageRank GraphFrames, calculé sur le multigraphe, équivaut à un PageRank pondéré par le nombre de transferts ; il est donc très proche du PageRank pondéré GraphX (corrélation de rang : `[À COMPLÉTER]`). Le `pageRank` GraphX sur le graphe agrégé ignore les poids.

**Temps d'exécution** : `[À COMPLÉTER : tableau du notebook 07]`. Sur des sous-graphes de 10 à 23 établissements, les deux temps sont dominés par la planification et le lancement des jobs, pas par le calcul.

**Interprétation.** La centralité mesure la **position structurelle** d'un établissement. Les CHU concentrent les transferts entrants parce que la règle du réseau leur réserve les transferts inter-groupes et le recours spécialisé : une centralité élevée traduit ce rôle de référence, **pas un dysfonctionnement ni une mauvaise pratique**.

### 7.5 Anomalies

**Règles d'alerte (seuils explicites)**

| Règle | Seuil | Résultat sur les données |
|---|---|---|
| R1 — transferts répétés | ≥ 4 transferts pour un même patient | `[À COMPLÉTER]` |
| R2 — concentration | part des transferts intra-groupe reçus ≥ 2 × la part attendue 1/(n−1) | `[À COMPLÉTER]` |
| R3 — boucle | patient transféré A → B puis B → A | `[À COMPLÉTER]` |
| R4 — inter-groupe hors CHU | destination dans un autre groupe et non CHU | `[À COMPLÉTER]` |

**Cohérence des données (contrôlée séparément)** : C1 — transfert vers un établissement inexistant : `[À COMPLÉTER]` ; C2 — transfert d'un établissement vers lui-même : `[À COMPLÉTER]`.

**Pertinence des règles.** Les données synthétiques contiennent peu de cas extrêmes. On a donc injecté des **cas témoins** connus (patients `P-999xx`) : un patient avec 4 transferts (R1), une boucle (R3), un transfert inter-groupe vers une clinique (R4), un auto-transfert (C2), une destination inexistante `F-999` (C1) et 60 transferts vers `F-038` (R2). Résultat : `[À COMPLÉTER : cas témoins détectés / manqués / détections inattendues]`.

Limites : R2 dépend de la taille du groupe (GHT-Atlantique compte 20 établissements contre 10 pour les autres) ; R1 et R3 peuvent signaler des parcours cliniquement justifiés (faux positifs) ; un transfert inter-groupe non conforme mais saisi avec une mauvaise destination ne serait vu que par C1 (cas manqué possible).

### 7.6 Restitution

Exports Parquet sous `lake/gold/graph_analysis/`, partitionnés par `hospital_group` : `graph_model/{vertices,edges}`, `gf_vertex_counts`, `gf_edge_counts`, `gf_transfer_group_control`, `gf_facility_metrics`, `gf_motif_chains_*`, `gf_motif_loops_*`, `gf_multi_facility_patients`, `anomalies`, `anomaly_rule_validation`, `gf_timings`, `graphx_*`, `facility_metrics_table`.

Visualisation : `notebooks/figures/graphe_transferts_par_groupe.png` (NetworkX + Matplotlib). Un panneau par groupe ; taille du nœud = PageRank pondéré, couleur = type d'établissement, épaisseur de l'arête = nombre de transferts, contour noir = CHU d'un autre groupe.

*Insérer la figure et le tableau de métriques par établissement (degrés, PageRank, composante connexe).*

---

## 8. Limites et perspectives

- **Rejeu accéléré** : l'historique est rejoué environ 240 fois plus vite que le temps réel (≈ 4 min de temps d'événement par seconde). Le watermark de 10 min est donc franchi en quelques secondes, ce qui rend la démonstration rapide mais demande des triggers courts pour bien observer les événements tardifs.
- **Ressources** : 2 Workers × 1 cœur et 1 Go. Cinq requêtes streaming simultanées font parfois dépasser l'intervalle de trigger (« batch falling behind ») ; nous avons fixé `spark.sql.shuffle.partitions = 4` pour limiter le coût des opérateurs avec état.
- **Broker unique** : facteur de réplication 1, donc aucune tolérance à la perte du broker.
- **Données synthétiques** : destinations de transfert aléatoires, d'où peu de motifs patients et d'anomalies réelles, et la nécessité des cas témoins.
- **Rattachement des patients** : un patient reçoit le groupe de sa première admission ; un découpage strict par groupe pourrait dupliquer les patients multi-groupes.
- **Perspectives** : schéma versionné (Schema Registry), `foreachBatch` + `MERGE` Delta pour des KPI mis à jour, orchestration (Airflow), tableau de bord sur la couche Gold.

---

## 9. Annexes

### 9.1 Versions

| Composant | Version |
|---|---|
| Apache Spark | 3.5.7 (image `apache/spark:3.5.7-scala2.12-java17-python3-ubuntu`) |
| Scala / Java / Python | 2.12 / 17 / 3.10 |
| Apache Kafka | 3.9.1 (KRaft) |
| Connecteur Kafka | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7` |
| Connecteur S3A | `org.apache.hadoop:hadoop-aws:3.3.4` |
| Delta Lake | `io.delta:delta-spark_2.12:3.3.2` |
| GraphFrames | `graphframes:graphframes:0.8.4-spark3.5-s_2.12` |
| MinIO | `RELEASE.2025-09-07T16-13-09Z` |
| JupyterLab | 4.4.10 |

### 9.2 Lancement (Jalon 2)

```powershell
docker compose up -d --build
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic urgences --partitions 3 --replication-factor 1
docker compose exec jupyter python3 /workspace/producer.py --mode kafka --rate 20
# Partie 4 : notebook 04 — Partie 5 : notebook 05 (arrêter le kernel précédent entre chaque notebook)
# Partie 6 : notebook 06, puis :
docker compose exec jupyter sh /graphx/run_graphx.sh
# puis notebook 07
docker compose exec minio mc ls --recursive local/lake/
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
```

### 9.3 Liste des captures obligatoires

1. Spark Master UI : 2 Workers actifs
2. DAG et stages dans Spark UI (Parties 2 et 3)
3. Sortie de `explain(True)` (Partie 3)
4. Sink console avec plusieurs micro-batches (Partie 4)
5. `mc ls --recursive local/lake/` : couches bronze, silver et gold
6. `DESCRIBE HISTORY` de la table Delta Gold
7. `kafka-consumer-groups.sh --describe` (Partie 5)
8. Partie 6 : modèle du graphe, motif GraphFrames, résultat d'un algorithme GraphX, contrôle des transferts entre groupes, comparaison des degrés, exports Parquet
