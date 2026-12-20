# « Qui pointe vers quoi ? » : fiche de réponse

Fiche de Mohammed pour la question du prof (tables et liens : [contracts.md](../contracts.md#storage-design)). Le schéma qui va avec : [data-map.svg](../data-map.svg).

## 1. Les phrases à retenir

> **HDFS garde tout tel que c'est arrivé ; HBase répond à toutes les questions de l'application.**
>
> Un trade a **un seul identifiant**, `event_id = binance:SYMBOLE:trade_id`, le même dans Kafka, HDFS et HBase.
>
> Dans HBase, **une référence est une clé de ligne** (ou un morceau de clé). Il n'y a ni jointure ni clé étrangère.

## 2. Suivre un trade jusqu'à son alerte

Exemple réel reçu en direct : `binance:BTCUSDT:6790368835`, le 25 octobre 2026 à 22:01:18.185 UTC (1,61344 BTC à 80 466 USDT, soit 129 827 USDT, au-dessus du seuil de 100 000).

| # | Où | Ce qu'on montre |
|---|---|---|
| 1 | **Kafka**, topic `crypto-trades` | la **clé** du message = `binance:BTCUSDT:6790368835` |
| 2 | **HDFS**, `/cryptopulse/raw/trades/date=2026-10-25/symbol=BTCUSDT/` | colonne `event_id` = même valeur |
| 3 | **HBase `trades`** | clé `BTCUSDT#1792965678185#006790368835`, `t:event_id` = même valeur |
| 4 | **HBase `alerts`** | clé `live#BTCUSDT#1792965678185#LARGE_TRADE#006790368835`, `a:ref_trade` = la clé de l'étape 3 |

Clé de `trades` = **symbole # temps en ms (13 chiffres) # trade_id (12 chiffres)**. Les zéros devant gardent l'ordre.

Les valeurs du trade et de l'alerte viennent de nos données réelles. Les clés HBase sont construites selon le plan : **à vérifier sur le cluster** quand les nouvelles tables seront remplies.

## 3. Les liens entre les tables

| Depuis | Champ | Vers |
|---|---|---|
| `alerts` | `a:ref_trade` | une ligne de `trades` (gros trade) |
| `alerts` | `a:ref_indicator` | une ligne de `indicators` (pic de volume, mouvement de prix) |
| `indicators`, `alerts` | début de la clé (`run`) | une ligne de `runs` |
| `news_by_symbol` | fin de la clé (`event_id`) | une ligne de `articles` |
| `candles` | `SYM` + période dans la clé | les `trades` de la période |
| `candles` | `a:*` | le **nombre** d'alertes `live` de la période |
| `candles` (`1d`) | `v:quote`, `v:trades` | la sortie MapReduce dans HDFS, même clé (ImportTsv) |
| `rejected` | toute la clé `topic#partition#offset` | le même message dans HDFS `raw/` |

**Si le prof demande « qui vérifie ces liens ? »** : personne dans HBase. Notre code écrit d'abord la ligne visée, puis celle qui pointe dessus. Si un job s'arrête au milieu, on le relance : il réécrit les mêmes clés.

## 4. Les « pourquoi »

| Question | Réponse |
|---|---|
| Une seule table `trades` pour le direct et l'historique ? | C'est la même chose venue de deux sources : les deux copies ont la même clé, donc une seule ligne. |
| `indicators` et `candles` séparées ? | Les indicateurs sont rapides, par minute et par run. Les bougies sont calculées plus tard à partir des données complètes de HDFS. |
| Le sentiment dans `articles` ? | Un article a un seul sentiment ; une autre table ajouterait juste une jointure. Deux familles (`c`, `s`) car deux messages différents. |
| Pourquoi `news_by_symbol` ? | `articles` est triée par id : impossible d'y demander « les dernières nouvelles BTC ». C'est un index fait à la main. |
| `run` en premier dans `indicators` et `alerts` ? | Chaque lecture concerne un seul run, et les replays restent séparés du direct. |
| Le symbole avant le temps ? | La période d'un symbole forme un bloc de lignes voisines : un seul scan. |
| `live#…` crée-t-il un point chaud ? | Oui, les écritures live vont sur une région. Acceptable avec 2 symboles et un RegionServer. |
| Des trades dans HBase **et** HDFS ? | HDFS sert à lire des fichiers entiers et à reconstruire ; HBase à trouver vite un trade ou une courte période. Le prix : deux copies. |

## 5. Le jour de la démo : prendre une vraie valeur

```sh
docker compose exec hbase-master hbase shell
```

Dans le shell, les 3 dernières alertes BTC (`$` est le caractère juste après `#`) :

```text
scan 'alerts', {STARTROW => 'live#BTCUSDT$', STOPROW => 'live#BTCUSDT#', REVERSED => true, LIMIT => 3}
```

Prendre la valeur de `a:ref_trade` d'une alerte `LARGE_TRADE`, puis :

```text
get 'trades', 'BTCUSDT#1792965678185#006790368835'
```

Le `t:event_id` obtenu est aussi la clé du message Kafka et la colonne `event_id` dans HDFS.
