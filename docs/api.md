# API CryptoPulse — contrat frontend

Spring Boot et Java 17 lisent directement les tables HBase alimentées par Spark. Voir le [schéma des clés et des colonnes](hbase-only.md#3-the-8-tables).

## Lancement et configuration

URL locale : **http://localhost:8081**. Le port 8080 reste celui de Spark. CORS autorise par défaut `http://localhost:5173` et `http://localhost:3000`.

Depuis la racine, Docker Desktop démarré :

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
docker compose up --build -d api
Invoke-RestMethod http://localhost:8081/actuator/health
```

Pour lancer Java hors Compose, les adresses de ZooKeeper et des serveurs HBase annoncées par le cluster doivent être accessibles depuis la machine. Le client Java partage une connexion ouverte à la première lecture.

```powershell
mvn -f backend/pom.xml spring-boot:run
```

Spring Boot lancé via Maven ne charge pas automatiquement `.env`. Exporter les variables dans le terminal ou l'IDE. Compose utilise l'interpolation de `.env`.

| Variable | Défaut local | Usage |
|---|---|---|
| `API_PORT` | `8081` | Port HTTP ; dans Compose, port hôte, conteneur fixé à 8081 |
| `API_CORS_ORIGINS` | localhost:5173 et localhost:3000 | Origines exactes séparées par virgules |
| `API_HBASE_ZOOKEEPER_QUORUM` | `zookeeper` | Hôte ou liste d'hôtes ZooKeeper |
| `API_HBASE_ZOOKEEPER_PORT` | `2181` | Port client ZooKeeper |
| `API_HBASE_ZOOKEEPER_ZNODE` | `/hbase` | Znode racine configuré par le cluster HBase |

Aucun secret dans Git. API de développement en lecture seule, sans authentification.

## Contrat commun

Toutes les routes sont des `GET`. Décimaux et scores : **chaînes JSON**. Compteurs : nombres entiers. Dates : ISO-8601 UTC. `null` reste null (première variation, baseline absente, etc.). Les cellules vides valent `null`, sauf les listes de symboles qui valent `[]`.

**Listes : tableaux JSON simples**, sans enveloppe `data` ou Spring Page. Une liste vide donne `200 []`. Analytics et détail replay enveloppent leurs tableaux comme indiqué ci-dessous.

Pagination : `page=0` par défaut, entre 0 et 19 ; `limit` entre 1 et 500. Les valeurs par défaut dépendent de la route. Pour charger une période complète, incrémenter `page` en conservant les mêmes filtres jusqu'à recevoir moins de `limit` éléments (ou un tableau vide). Pour le détail replay, continuer jusqu'à ce que **les deux** tableaux contiennent moins de `limit` éléments. Si la page 19 est pleine, réduire la période et relancer la pagination.

Symboles supportés : `BTCUSDT`, `ETHUSDT` (normalisation en majuscules). Paramètres temporels : `from` inclusif, `to` exclusif, date avec fuseau ; `from < to`. Les fenêtres filtrent `window_start`, les alertes/sentiments `event_time`. Les lectures sans symbole fusionnent les scans BTC et ETH par date puis par clé avant pagination. Chaque scan lit au plus `(page + 1) × limit` résultats. Les filtres de type, gravité et label sont appliqués sur le serveur.

La clé commence par `run_id#symbole#`. `live` produit `mode=live`, tout autre identifiant donne `mode=replay`. Identifiants de run : 1 à 80 lettres, chiffres, tirets ou underscores. Le sentiment est éditorial global, sans partition replay dans le contrat Spark actuel.

## Routes

| Route | Paramètres | Réponse / ordre |
|---|---|---|
| `/api/live` | `symbol=BTCUSDT`, `limit=60`, `page=0` | Tableau d'indicateurs live, récent → ancien |
| `/api/alerts` | `symbol,type,severity,from,to,run_id` optionnels ; `limit=100,page=0` | Tableau d'alertes, récent → ancien |
| `/api/sentiment` | `symbol,label,from,to` optionnels ; `limit=50,page=0` | Tableau de sentiments, récent → ancien |
| `/api/analytics` | `symbol,from,to` obligatoires ; `run_id=live,limit=500,page=0` | `{symbol,from,to,run_id,indicators:[...]}`, ancien → récent |
| `/api/replay/runs` | `limit=100,page=0` | Tableau des runs disponibles, début décroissant |
| `/api/replay/{runId}` | `symbol,from,to` optionnels ; `limit=500,page=0` | `{run_id,indicators:[...],alerts:[...]}`, chaque tableau ancien → récent |
| `/api/history/candles` | `symbol,interval,from,to` obligatoires ; `interval=1h` ou `1d` | Tableau de bougies HBase, ancien → récent |
| `/api/history/trades` | `symbol,from,to` obligatoires ; `limit=50` par défaut, de 1 à 500 | Tableau de trades HBase, ancien → récent |

`type` : `VOLUME_SPIKE`, `PRICE_MOVE`, `LARGE_TRADE`. `severity` : `warning`, `critical`. `label` : `positive`, `neutral`, `negative`. `/api/replay/live` est refusé. Un run inconnu donne des tableaux vides, ce qui ne constitue pas un statut de job.

La table `runs` fournit `run_id`, `symbols`, `indicator_count`, `alert_count`, `status` (`running`, `complete`, `failed`), `start` et `end` (`data_start`, `data_end`). La ligne `live` est exclue. Les runs sans début connu apparaissent en dernier.

## Exemples pour Mohammed

Dans React : `VITE_API_URL=http://localhost:8081` si le client ajoute `/api`. Avec une base incluant déjà `/api`, ne pas l'ajouter une seconde fois. Polling live/alertes toutes les 30 s.

```powershell
Invoke-RestMethod 'http://localhost:8081/api/live?symbol=BTCUSDT&limit=60'
Invoke-RestMethod 'http://localhost:8081/api/alerts?type=VOLUME_SPIKE&severity=critical'
Invoke-RestMethod 'http://localhost:8081/api/sentiment?symbol=BTCUSDT&label=positive'
Invoke-RestMethod 'http://localhost:8081/api/analytics?symbol=BTCUSDT&from=2026-10-16T09:00:00Z&to=2026-10-16T10:00:00Z'
Invoke-RestMethod 'http://localhost:8081/api/replay/runs'
Invoke-RestMethod 'http://localhost:8081/api/replay/replay-btc-demo?symbol=BTCUSDT'
Invoke-RestMethod 'http://localhost:8081/api/analytics?symbol=BTCUSDT&from=2026-10-16T09:00:00Z&to=2026-10-16T10:00:00Z&run_id=replay-btc-demo'
Invoke-RestMethod 'http://localhost:8081/api/alerts?run_id=replay-btc-demo'
```

Élément indicateur (même forme dans live, analytics et replay) :

```json
{"symbol":"BTCUSDT","run_id":"live","mode":"live","window_start":"2026-10-16T09:00:00Z","window_end":"2026-10-16T09:01:00Z","trade_count":10,"base_volume":"1.25","quote_volume":"83750.125","min_price":"67000.10","max_price":"67000.10","avg_price":"67000.10","open_price":"67000.10","close_price":"67000.10","change_pct":null,"prev_window_start":null,"updated_at":"2026-10-16T09:02:00Z"}
```

Élément alerte :

```json
{"symbol":"BTCUSDT","run_id":"live","mode":"live","type":"VOLUME_SPIKE","severity":"critical","event_time":"2026-10-16T09:01:00Z","window_start":"2026-10-16T09:00:00Z","observed_value":"4.2","threshold":"2.0","baseline":"50820.0","unit":"ratio","reason":"Synthetic demo: volume is 4.2 times the previous 20-window mean.","ref_event_id":null,"created_at":"2026-10-16T09:02:00Z"}
```

Élément sentiment :

```json
{"event_id":"sentiment:rss:demo","source_event_id":"rss:demo","source_topic":"crypto-news","source":"rss","title":"Bitcoin glisse sous 80 000 $","url":"https://example.org/article","symbols":["BTC"],"trade_symbols":["BTCUSDT"],"label":"positive","score":"0.64","model":"vader","event_time":"2026-10-16T09:00:00Z","processed_at":"2026-10-16T09:01:00Z","stored_at":"2026-10-16T09:02:00Z"}
```

Le sentiment lit `news_by_symbol` pour la paire ou `ALL`, puis récupère `articles` en une seule lecture groupée par page. Si le contenu manque, afficher `source_event_id`. Pas de `summary` analytics : afficher les graphiques et les valeurs Spark. La variation provient de Spark et utilise les **clôtures** ; aucun recalcul dans l'API ou React.

## Historique

`trades` contient les archives et le flux direct. Le filtre sur `t:source` exclut `demo-burst` avant la limite. Les bougies proviennent de `candles`.

```powershell
Invoke-RestMethod 'http://localhost:8081/actuator/health/hbase'
Invoke-RestMethod 'http://localhost:8081/api/history/candles?symbol=BTCUSDT&interval=1h&from=2026-07-01T00:00:00Z&to=2026-07-04T00:00:00Z'
Invoke-RestMethod 'http://localhost:8081/api/history/trades?symbol=BTCUSDT&from=2026-07-01T13:00:00Z&to=2026-07-01T14:00:00Z&limit=50'
```

Les deux routes retournent un tableau JSON simple. Les bornes `from` inclusive et `to` exclusive s'appliquent à `period_start` pour les bougies et à `trade_time` pour les trades. Pour charger les trades d'une bougie, passer son `period_start` et son `period_end`. La route des bougies renvoie toutes les lignes de la période. La route des trades renvoie au plus `limit` lignes et n'utilise pas `page`.

Exemple de bougie.

```json
{"row_key":"BTCUSDT#1h#2026070113","symbol":"BTCUSDT","interval":"1h","period_start":"2026-07-01T13:00:00Z","period_end":"2026-07-01T14:00:00Z","open":"67010.20","high":"67390.00","low":"66905.15","close":"67288.40","base_volume":"6123.418200","quote_volume":"411235610.55","trade_count":104233,"alerts":{"volume_spike":1,"price_move":0,"large_trade":2}}
```

Exemple de trade.

```json
{"row_key":"BTCUSDT#1782910800064#003651234567","event_id":"binance:BTCUSDT:3651234567","symbol":"BTCUSDT","trade_id":3651234567,"trade_time":"2026-07-01T13:00:00.064Z","price":"67012.40","quantity":"0.00976","quote_volume":"654.04","is_buyer_maker":false}
```

Une colonne d'alerte absente vaut `0`. Les autres colonnes absentes valent `null`, notamment les prix d'une bougie quotidienne si MapReduce a chargé le volume et que Spark n'a pas encore renseigné les prix. Les trades historiques et les bougies complètes sont alimentés par les jobs Spark. Une plage sans résultat donne `200 []`. HBase indisponible donne `503 DATA_UNAVAILABLE` pour les lectures qui nécessitent le cluster.

## Erreurs, santé et OpenAPI

`400 INVALID_ARGUMENT` : filtre invalide/manquant ; `503 DATA_UNAVAILABLE` : HBase indisponible ; `500 INTERNAL_ERROR` : document illisible ; routes inconnues 404, méthode non supportée 405. Exemple :

```json
{"code":"INVALID_ARGUMENT","message":"Unknown symbol: XYZ","timestamp":"2026-10-24T12:00:00Z"}
```

Les erreurs masquent les informations de connexion. La readiness vérifie les sept tables lues par l'API. Une table vide reste disponible. La liveness vérifie le processus indépendamment du cluster. Swagger est à `/swagger-ui.html`, OpenAPI à `/v3/api-docs`.

## Vérification

```powershell
mvn -f backend/pom.xml verify
docker compose config --quiet
Invoke-RestMethod http://localhost:8081/actuator/health/readiness
python scripts/check_hbase_api.py --run replay-btc-demo --day 2026-07-01
```

Les tests Maven utilisent des lignes HBase en mémoire et simulent une panne de connexion. Le script interroge les huit routes en lecture seule et exige des données pour chacune. Il nécessite un cluster alimenté par les jobs HBase, un replay terminé pour le symbole et des bougies et transactions pour la journée UTC choisie. Adapter `--symbol`, `--day`, `--run` et `--base` selon la machine.

Pour la vérification dans React, depuis `dashboard/`, avec les dépendances installées, lancer dans PowerShell :

```powershell
$env:VITE_USE_MOCKS = 'false'
$env:VITE_API_URL = 'http://localhost:8081'
npm run dev
```

Vérifier le prix de la page d'accueil, les fenêtres Live, le filtrage des alertes, le sentiment, le graphique Analytics, le statut et le détail du replay. Dans History, sélectionner une bougie de la période chargée et vérifier ses transactions. Une réponse vide est normale tant que Spark n'a pas rempli la table.

