# « Qui pointe vers quoi ? » : fiche de réponse

Fiche de Mohammed pour la question du prof (tâche 5 de [hadoop-hbase.md](../hadoop-hbase.md#8-tasks)). Le schéma qui va avec : [data-map.svg](../data-map.svg).

## 1. La phrase à retenir

> Un trade a **un seul identifiant** : `event_id = binance:SYMBOLE:trade_id`.
> On retrouve **la même valeur** dans Kafka, MongoDB, HDFS et HBase.

## 2. Suivre un trade

Exemple : `binance:BTCUSDT:123456789` (le 1er juillet 2026 à 00:00:06.739 UTC).

| # | Où | Ce qu'on montre |
|---|---|---|
| 1 | **Kafka**, topic `crypto-trades` | la **clé** du message = `binance:BTCUSDT:123456789` |
| 2 | **MongoDB**, collection `trades` | `_id` = `binance:BTCUSDT:123456789` |
| 3 | **HDFS**, `/cryptopulse/raw/trades/date=2026-07-01/symbol=BTCUSDT/` | colonne `event_id` = même valeur |
| 4 | **HBase**, table `trades_history` | `t:event_id` = même valeur, et le `trade_id` est dans la clé de ligne `BTCUSDT#1782864006739#000123456789` |

Clé HBase = **symbole # temps en ms (13 chiffres) # trade_id (12 chiffres)**. Les zéros devant gardent l'ordre du temps.

## 3. Les autres liens (une ligne chacun)

- `trades_rejected._id` = `topic:partition:offset`. C'est le même trio que dans HDFS `raw`.
- `alerts.ref_event_id` → `trades._id` : le trade qui a déclenché un `LARGE_TRADE`.
- `sentiment.source_event_id` → `news._id` ou `social_posts._id`.
- `sentiment.trade_symbols` → `indicators.symbol`.
- Dossier HDFS `symbol=BTCUSDT/` = préfixe `BTCUSDT#` des clés HBase : on découpe les données de la même façon.
- HBase `candles` `BTCUSDT#1h#2026070113` = la même heure que les 60 `indicators` live de MongoDB. On les compare, ce n'est pas une référence.
- `candles` `a:*` = **nombre** d'alertes live de la période.
- `candles` `v:quote` et `v:trades` (lignes `1d`) viennent du job **MapReduce**, chargés avec **ImportTsv**, avec la même clé.
- `replay.py --source hbase` lit `trades_history` et écrit des `indicators` avec `run_id = replay-…`.

## 4. La différence à dire

- **MongoDB** relie les documents par `_id`. L'application suit la référence.
- **HBase** n'a pas de jointure. Le chemin d'accès est **dans la clé de ligne** (symbole, puis temps). Chaque lecture est **un seul scan** d'une plage de clés.

## 5. Le jour de la démo : prendre une vraie valeur

Les valeurs ci-dessus sont des exemples. Avant la présentation, remplacez-les par un vrai trade :

1. MongoDB, prendre un trade :
   ```sh
   docker compose exec mongo mongosh --quiet crypto_pulse --eval 'db.trades.findOne({symbol: "BTCUSDT"}, {_id: 1, trade_id: 1, event_time: 1})'
   ```
2. Kafka, voir la clé des messages :
   ```sh
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 --topic crypto-trades --property print.key=true --max-messages 3
   ```
3. HDFS, montrer la partition du jour :
   ```sh
   docker compose exec namenode hdfs dfs -ls /cryptopulse/raw/trades/date=2026-07-01/symbol=BTCUSDT/
   ```
4. HBase, lire la ligne :
   ```sh
   docker compose exec hbase-master hbase shell
   scan 'trades_history', {STARTROW => 'BTCUSDT#1782864006739', LIMIT => 1}
   ```
   Ou plus simple : la page **History** du dashboard affiche la clé de ligne de chaque trade.

Un trade live se retrouve dans HBase quand l'archive Binance de son mois est chargée. Pour un trade live tout récent, montrez les étapes 1 à 3, puis faites l'étape 4 avec un trade du mois chargé.
