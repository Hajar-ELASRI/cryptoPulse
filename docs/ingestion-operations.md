# CryptoPulse — exploitation et transmission de la partie Hajar

## Démarrage

Installer Docker Desktop avec le moteur Linux actif et Git. Copier `.env.example` vers `.env` si ce fichier local n'existe pas encore, puis exécuter à la racine :

```sh
docker compose up --build -d
docker compose ps -a
docker compose logs --tail 30 binance-collector rss-collector sentiment
```

Les services ponctuels `kafka-storage-init`, `kafka-init`, `mongo-init`, `hadoop-storage-init` et `hadoop-init` doivent terminer avec le code 0. Leur état `Exited (0)` est normal. Les services `*-storage-init` corrigent les droits des volumes neufs; les autres créent les topics, les dossiers HDFS et les tables HBase de manière répétable. MongoDB démarre encore, le temps que les jobs Spark et l'API passent à HBase ([plan](hbase-only.md)).

Les images par défaut sont Kafka `4.3.1`, Hadoop `3.4.3`, HBase `2.5.16`, ZooKeeper `3.9.7` et Spark `3.5.9-scala2.12-java17-python3-ubuntu`. `KAFKA_IMAGE` et `SPARK_IMAGE` permettent des substitutions explicites dans `.env`; les membres doivent utiliser les mêmes versions. Ne pas rétrograder un broker sur un volume initialisé avec une version plus récente.

## Vérification opérationnelle reproductible

```sh
docker compose --profile verify run --build --rm ingestion-check
```

Cette commande retourne un rapport JSON et le code 0 si les contrôles réussissent, le code 1 sinon. Elle vérifie :

- les dossiers HDFS et les 8 tables HBase avec leurs familles de colonnes;
- l'enregistrement d'au moins un worker Spark;
- l'existence des quatre topics Kafka avec trois partitions chacun;
- trois événements récents disponibles par topic `crypto-trades`, `crypto-news` et `crypto-sentiment`, avec leurs types, identifiants, clés Kafka, timestamps et métadonnées.

Le contrôle lit des événements sans modifier les offsets des consommateurs existants. Il attend jusqu'à 90 secondes par phase qui nécessite une attente; cette durée et le nombre d'échantillons sont configurables :

```sh
docker compose --profile verify run --rm ingestion-check python -m scripts.verify_ingestion --samples 5 --timeout 120
```

Il s'agit d'une vérification d'échantillons d'ingestion et de l'infrastructure. Elle ne valide pas les futurs calculs Spark, les routes API ou le dashboard. Le topic Reddit est contrôlé même si aucun message social n'est disponible; le flux social n'est pas obligatoire pour réussir ce contrôle.

## Historique : commencer par un échantillon

Pour une vérification peu volumineuse et reproductible, utiliser le mois de janvier 2025 sur `BNBBTC` et limiter le nombre de lignes traitées par archive :

```sh
docker compose --profile history run --build --rm -e HISTORY_SYMBOLS=BNBBTC -e HISTORY_PERIODS=2025-01 -e HISTORY_MAX_ROWS=1000 historical-loader
```

`HISTORY_PERIODS` contient des mois terminés au format `YYYY-MM`, séparés par des virgules; il remplace `HISTORY_MONTHS`. `HISTORY_MAX_ROWS=1000` importe au plus les 1 000 premières lignes valides de chaque archive. Le ZIP complet est néanmoins téléchargé et mis en cache sous `data/history`.

Relancer exactement la même commande permet de vérifier l'idempotence : si les 1 000 lignes sont déjà présentes, le log indique `0 new trades`. L'import utilise des insertions par lots, tolère les doublons de l'index unique `(symbol, trade_id)` et conserve les documents existants. Les lots validés sont suivis dans `history_imports`.

Pour importer le mois entier du symbole choisi :

```sh
docker compose --profile history run --rm -e HISTORY_SYMBOLS=BNBBTC -e HISTORY_PERIODS=2025-01 -e HISTORY_MAX_ROWS=0 historical-loader
```

Pour les trois derniers mois terminés de BTC/ETH, laisser `HISTORY_PERIODS` vide, remettre `HISTORY_MAX_ROWS=0` et configurer `HISTORY_SYMBOLS` / `HISTORY_MONTHS` dans `.env`. Les archives BTC/ETH sont beaucoup plus volumineuses que l'échantillon d'intégration : augmenter progressivement le volume retenu par l'équipe.

```sh
docker compose exec mongo mongosh --quiet crypto_pulse --eval 'db.trades_history.countDocuments({symbol:"BNBBTC"})'
```

Les prix et quantités historiques restent des chaînes décimales. `event_time` est une date BSON UTC, y compris pour les archives Binance récentes dont l'horodatage source est en microsecondes. Les valeurs non finies, nulles, négatives et les booléens CSV mal formés sont rejetés.

## Adresses pour chaque membre

- Ali / Spark dans Docker : Kafka `kafka:19092`, Mongo `mongodb://mongo:27017`, base `crypto_pulse`, master `spark://spark-master:7077`. Choisir des checkpoints persistants pour ses jobs; le volume existant du master ne configure pas automatiquement les checkpoints d'un futur driver.
- Mossab / Spring Boot sur la machine : Mongo `mongodb://localhost:27017/crypto_pulse`. Dans le réseau Compose : `mongodb://mongo:27017/crypto_pulse`.
- Mohammed : l'application consommera l'API de Mossab; elle n'accède pas directement à Kafka/Mongo. L'UI Spark de diagnostic est accessible sur `http://localhost:8080`.
- Les membres qui exécutent un consommateur Kafka sur la machine utilisent `localhost:9092`; les conteneurs du réseau Compose utilisent `kafka:19092`.

Le contrat Kafka existant n'a pas changé. Les prix/quantités live sont des chaînes décimales; les clés sont les `event_id`. Les RSS peuvent republier après redémarrage avec le même identifiant stable. Ali doit donc conserver la déduplication prévue et les écritures Mongo idempotentes. Le sentiment est livré au moins une fois : son offset source est validé après livraison, et un arrêt entre ces deux opérations peut produire le même identifiant une seconde fois.

Les symboles de transactions sont des paires (`BTCUSDT`), ceux du sentiment des actifs (`BTC`, `ETH`). Ali doit définir et documenter l'association avant d'agréger les deux flux. VADER traite du texte anglais et reconnaît maintenant aussi les symboles ponctués et cashtags comme `$BTC`; ce n'est pas une analyse causale du marché.

## Reddit

Reddit est optionnel. Configurer localement `REDDIT_CLIENT_ID`, `REDDIT_CLIENT_SECRET` et un vrai `REDDIT_USER_AGENT`, puis :

```sh
docker compose --profile reddit up --build -d reddit-collector
docker compose logs --tail 30 reddit-collector
```

Sans ces identifiants, laisser le profil désactivé. `.env`, les données et les fichiers temporaires sont exclus du dépôt. Le contexte de construction Docker exclut également `.env`, Git et les données téléchargées.

## Diagnostic et arrêt

- Erreur de téléchargement d'image : relancer le téléchargement; ne pas interpréter un échec réseau comme une validation de l'application.
- Kafka ne démarre pas : lire `docker compose logs kafka kafka-storage-init`. Le correctif des droits du volume est intégré; vérifier que l'init termine avec succès.
- Aucun événement RSS/transaction : inspecter les logs des collecteurs et la connectivité aux sources; le contrôle d'ingestion doit échouer s'il manque un flux obligatoire.
- Spark absent du rapport : vérifier `docker compose logs spark-master spark-worker` et la présence d'un worker `ALIVE` dans l'UI. Le worker est limité à 2 cœurs et 1 Go pour ce prototype.
- Les données sources absentes ne doivent pas être présentées comme un flux réel; préparer les mocks identifiés du frontend et les archives déjà importées pour la soutenance.

```sh
docker compose stop
docker compose up -d
```

Ces commandes conservent les volumes et le cache historique. Les paramètres et résultats de la validation effective sont dans [`validation-ingestion.md`](validation-ingestion.md).

## Import long avec reprise

Le téléchargeur garde un fichier `*.zip.part` et reprend avec HTTP Range après une coupure. Si le serveur renvoie le fichier entier, le fichier partiel est remplacé plutôt que concaténé. Le ZIP est contrôlé avant import. Les tentatives réseau sont limitées à huit par appel.

Dans Mongo, chaque lot validé est suivi dans `history_imports`. Pour reprendre, l'empreinte SHA-256 du fichier et le nombre de transactions déjà stockées dans la plage d'identifiants doivent correspondre au checkpoint. Un import terminé et cohérent est ignoré. Un checkpoint incohérent provoque une relecture avec conservation des lignes existantes. Les archives ne sont pas décompressées en entier sur disque.

`HISTORY_MIN_FREE_GB=10` garde une réserve sur le disque partagé avec `data/history`. Si cette réserve est atteinte, le processus échoue en conservant les données et son point de reprise. Une panne après une insertion mais avant son checkpoint peut faire rejouer un lot, sans créer de doublons. Exécuter un seul importeur à la fois sur ces archives.

Pour lancer BTC/ETH sur juillet à septembre 2026 dans un conteneur nommé, depuis un terminal à la racine :

```sh
docker compose --profile history build historical-loader
docker compose --profile history run -d --name cryptopulse-history-btc-eth -e HISTORY_SYMBOLS=BTCUSDT,ETHUSDT -e HISTORY_PERIODS=2026-07,2026-08,2026-09 -e HISTORY_MAX_ROWS=0 historical-loader
docker update --restart=on-failure:3 cryptopulse-history-btc-eth
docker logs --tail 20 cryptopulse-history-btc-eth
```

Le nom doit être libre au premier lancement. Ne pas relancer `run` si le conteneur existe déjà :

```sh
docker inspect cryptopulse-history-btc-eth --format '{{.State.Status}} exit={{.State.ExitCode}}'
docker start cryptopulse-history-btc-eth
```

L'option `docker update` est explicite car `compose run` n'a pas conservé la politique de redémarrage lors du lancement contrôlé. La politique retente jusqu'à trois sorties en erreur; elle ne remplace pas un démarrage manuel après arrêt du moteur Docker. Le téléchargement et l'import restent longs : un conteneur démarré ne prouve pas que les six archives sont terminées.

Contrôler les points de reprise :

```sh
docker compose exec mongo mongosh --quiet crypto_pulse --eval 'db.history_imports.find({}, {_id:1,symbol:1,rows_processed:1,status:1,updated_at:1}).toArray()'
```

Les six documents doivent avoir `status: "complete"` pour confirmer la fin de la série. Aucun document n'est créé avant le premier lot Mongo validé : consulter aussi les logs pendant le téléchargement. Le statut `running` indique le dernier lot validé, pas la santé actuelle du processus.

Un rapport récapitulatif en JSON est également disponible. `--verify` recompte les plages stockées et `--require-complete` retourne le code 1 tant que la série n'est pas finie :

Pour le conteneur nommé encore actif :

```sh
docker exec cryptopulse-history-btc-eth python -m scripts.history_status --verify
```

Pour un contrôle indépendant, même après la fin du conteneur :

```sh
docker compose --profile history run --rm --no-deps -e HISTORY_PERIODS=2026-07,2026-08,2026-09 historical-loader python -m scripts.history_status --verify --require-complete
```

Si Docker est indisponible, les archives peuvent être préparées depuis Windows avec Python et `requests` déjà installé, sans MongoDB. Arrêter le téléchargement indépendant avant de laisser un importeur télécharger les mêmes fichiers en parallèle :

```powershell
$env:HISTORY_DIR = 'data/history'
$env:HISTORY_SYMBOLS = 'BTCUSDT,ETHUSDT'
$env:HISTORY_PERIODS = '2026-07,2026-08,2026-09'
python -m scripts.history_download
```

L'inventaire `data/history/download-inventory.json` est mis à jour après chaque ZIP validé. Les fichiers partiels sont conservés en cas de coupure; le même outil peut être relancé. La préparation des ZIP n'est pas un import dans MongoDB.

Vérifications de récupération (une base de test distincte et jetable est créée puis supprimée par chaque test) :

```powershell
docker compose --profile history run --rm -v "${PWD}/tests:/app/tests:ro" -e MONGO_TEST_URI=mongodb://mongo:27017 historical-loader python -m unittest discover -s tests -v
```

## Hadoop et HBase

Tables, clés et tâches : [hbase-only.md](hbase-only.md). Dossiers HDFS et job MapReduce : [hadoop-hbase.md](hadoop-hbase.md).

| Service | Image | Rôle | Accès depuis la machine |
|---|---|---|---|
| `hadoop-storage-init` | `apache/hadoop:3.4.3` | donne les volumes HDFS à l'utilisateur `hadoop` (uid 1000), puis s'arrête | — |
| `namenode` | `apache/hadoop:3.4.3` | HDFS : métadonnées, WebHDFS | http://localhost:9870 |
| `datanode` | `apache/hadoop:3.4.3` | HDFS : blocs (réplication 1) | — |
| `resourcemanager` (profil `hadoop`) | `apache/hadoop:3.4.3` | YARN : planification des jobs MapReduce | http://localhost:8088 |
| `nodemanager` (profil `hadoop`) | `apache/hadoop:3.4.3` | YARN : exécute les tâches (2 Go, 2 vcores; `python3` pour Hadoop Streaming) | — |
| `zookeeper` | `zookeeper:3.9.7` | coordination HBase, `zookeeper:2181` | — |
| `hbase-master` | `cryptopulse-hbase:2.5.16` (`hbase/Dockerfile`) | HBase master, données sous `hdfs://namenode:8020/hbase` | http://localhost:16010 |
| `hbase-regionserver` | idem | régions des tables, annoncé sous le nom `hbase-regionserver` | — |
| `hbase-thrift` | idem | serveur Thrift v1 (buffered, binary) pour Python, `hbase-thrift:9090` | — |
| `hadoop-init` | idem | dossiers HDFS et 8 tables HBase, puis s'arrête | — |

La configuration Hadoop commune est dans `hadoop/hadoop.env` (une ligne `FICHIER.XML_clé=valeur` par propriété); celle de HBase dans `hbase/hbase-site.xml`. L'image HBase est construite sur l'image Hadoop : `hbase`, `hdfs` et `mapred` y sont disponibles avec la même configuration, ce qui sert à `hadoop-init` et au job MapReduce de Mossab.

### Démarrer et contrôler

HDFS, ZooKeeper et HBase démarrent avec la pile habituelle. Seul YARN (`resourcemanager`, `nodemanager`), utile uniquement pour le job MapReduce, reste dans le profil `hadoop` :

```sh
docker compose up -d --build                     # tout sauf YARN
docker compose --profile hadoop up -d            # ajoute YARN
docker compose ps -a
docker compose logs hadoop-init | grep -E "created|present|finished"
```

`hadoop-storage-init` et `hadoop-init` doivent finir en `Exited (0)`; les autres services passent `healthy`. `hbase-regionserver` ne l'est qu'une fois accepté par le master. `api` et les jobs Spark attendent la fin de `hadoop-init` et `hbase-thrift`. Le premier démarrage formate le NameNode (volume vide uniquement). Compter deux à quatre minutes avant que HBase soit prêt. Pour ne lancer que le stockage, sans Kafka, Spark ni collecteurs :

```sh
docker compose up -d --build hadoop-init hbase-thrift
```

`hadoop-init` est idempotent : relancé, il crée seulement ce qui manque (dossier, table ou famille de colonnes) et affiche `present` pour le reste. Il ne supprime jamais de données : une ancienne table `trades_history` reste en place jusqu'à sa suppression manuelle (section 9 du [plan](hbase-only.md)).

```sh
docker compose up --build hadoop-init
```

Les 8 tables sont définies dans `hbase/init/tables.rb`; leurs clés et colonnes dans la section 3 du [plan](hbase-only.md) :

| Table | Familles | Particularité |
|---|---|---|
| `trades` | `t` | 3 régions (découpée à `BTCUSDT` et `ETHUSDT`) |
| `indicators` | `i` | |
| `candles` | `p`, `v`, `a` | 3 régions (mêmes coupures) |
| `alerts` | `a` | |
| `articles` | `c`, `s` | |
| `news_by_symbol` | `n` | |
| `runs` | `r` | |
| `rejected` | `e` | lignes effacées après 30 jours (TTL) |

Contrôle reproductible du stockage seul (code 0 si tout répond) : `hadoop` vérifie les dossiers HDFS et `/hbase`, `hbase` vérifie les 8 tables, leurs familles et une lecture de chacune via Thrift :

```sh
docker compose --profile verify run --build --rm --no-deps ingestion-check python -m scripts.verify_ingestion --checks hadoop,hbase
```

Par défaut, les quatre contrôles sont lancés : `hadoop,hbase,spark,kafka_events`.

Contrôles manuels utiles pour la démo :

```sh
docker compose exec namenode hdfs dfs -ls -R /cryptopulse
docker compose exec namenode hdfs dfs -du -h /hbase
docker compose exec hbase-master hbase shell
#   list_regions 'trades'             -> 3 régions : avant BTCUSDT, BTCUSDT..., ETHUSDT...
```

Les dossiers `/cryptopulse/...` appartiennent à `hadoop`, le super-utilisateur HDFS (celui qui exécute le NameNode). Les jobs Spark, le chargeur et MapReduce agissent sous ce nom (`HADOOP_USER_NAME=hadoop`). `/tmp` est en `1777` pour les fichiers de staging YARN.

### Historique vers HDFS

`historical_loader.py` copie chaque archive téléchargée dans HDFS par WebHDFS (`HDFS_WEBHDFS_URL=http://namenode:9870`, pas de client Hadoop dans l'image Python) :

- `history/archives/SYM-trades-YYYY-MM.zip`, l'archive telle que téléchargée;
- `history/csv/symbol=SYM/SYM-trades-YYYY-MM.csv.gz`, son CSV compressé en gzip à la volée (entrée de Spark `history_load` et du job MapReduce).

Chaque fichier est d'abord écrit sous un nom caché (`.NOM.copying`), sa taille est vérifiée, puis il est renommé : un fichier visible sous son nom final est complet. Une relance saute ce qui est déjà présent (`HDFS archive present, csv present`); une archive HDFS de taille différente est remplacée. `HISTORY_MAX_ROWS` ne limite que l'import MongoDB : HDFS reçoit toujours le mois entier.

Deux interrupteurs dans `.env` (section 7 du plan) :

| Variable | Défaut `.env.example` | Effet |
|---|---|---|
| `HISTORY_HDFS_WRITES` | `true` | copie vers HDFS; exige le profil `hadoop` démarré et `hadoop-init` terminé, sinon le chargeur s'arrête avec un message explicite |
| `HISTORY_MONGO_WRITES` | `true` | import dans `trades_history` comme avant; passer à `false` à l'étape 4, quand `replay --source hbase` donne les mêmes résultats que `mongo` |

Un `.env` créé avant ce changement n'a pas ces lignes : le chargeur garde alors l'ancien comportement (MongoDB seul). Exemple, un mois de BTCUSDT vers HDFS seulement (le `--no-deps` évite de démarrer MongoDB) :

```sh
docker compose --profile history run --build --rm --no-deps -e HISTORY_SYMBOLS=BTCUSDT -e HISTORY_PERIODS=2026-07 -e HISTORY_MONGO_WRITES=false historical-loader
docker compose exec namenode hdfs dfs -ls -R /cryptopulse/history
```

La suite (Parquet, `trades_history`, bougies) est décrite dans [spark-operations.md](spark-operations.md#history-in-hdfs-and-hbase).

### Job MapReduce sur YARN

`batch/run_daily_volume.sh` (Mossab) se lance dans l'image HBase, qui a `mapred`, `hdfs` et `hbase` avec la configuration du cluster. Démarrer YARN avant : `docker compose --profile hadoop up -d nodemanager`. Le job apparaît dans http://localhost:8088 :

```sh
docker compose --profile hadoop run --rm --no-deps -v ./batch:/batch:ro hadoop-init bash /batch/run_daily_volume.sh 202607311200
```

### Arrêter, réinitialiser

```sh
docker compose --profile hadoop stop            # garde HDFS, HBase et ZooKeeper
docker compose --profile hadoop up -d           # reprend avec les mêmes données
```

Réinitialiser uniquement Hadoop/HBase (efface HDFS, donc aussi les tables HBase qui y sont stockées; MongoDB, Kafka et `data/history` ne sont pas touchés) :

```sh
docker compose --profile hadoop rm -sf hadoop-storage-init namenode datanode resourcemanager nodemanager zookeeper hbase-master hbase-regionserver hbase-thrift hadoop-init
docker volume rm cryptopulse_hdfs-namenode cryptopulse_hdfs-datanode cryptopulse_zookeeper-data cryptopulse_zookeeper-datalog
docker compose up -d hadoop-init hbase-thrift    # ajouter --profile hadoop et nodemanager pour YARN
```

Effacer HDFS sans ZooKeeper (ou l'inverse) laisse HBase avec des métadonnées qui ne correspondent plus aux fichiers : supprimer les quatre volumes ensemble. Ne pas utiliser `docker compose down -v`, qui effacerait aussi MongoDB et Kafka.

### Limites connues

- `apache/hadoop` n'est publié que pour `linux/amd64`. Compose le demande explicitement (`platform: linux/amd64`); sur un Mac Apple silicon, Docker Desktop l'exécute en émulation (Rosetta) : ça fonctionne, plus lentement. Activer « Use Rosetta for x86_64/amd64 emulation » dans les réglages de Docker Desktop.
- Mémoire : environ 2,5 Go au repos avec YARN, 1,6 Go sans (YARN utilise jusqu'à 2 Go de plus pendant un job). Avec la pile complète, prévoir au moins 8 Go pour Docker; arrêter les collecteurs pendant les gros chargements si besoin.
- Un seul DataNode, réplication 1, pas de haute disponibilité : c'est un prototype de démonstration, pas un cluster.
- Diagnostic : `docker compose logs --tail 50 namenode datanode hbase-master hbase-regionserver`. Si `hadoop-init` attend HBase indéfiniment, vérifier que `hbase-regionserver` est `healthy` et visible dans http://localhost:16010.
