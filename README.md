## TP 3 : du staging au mart

**Source** : API Vélib' Métropole (`station_status.json`), une ligne par station.

**Clé métier** (table `integration.velib_station_etat`) : `station_id` + `last_reported_at`.
Une ligne = l'état d'une station à un instant donné. Si le même relevé arrive plusieurs
fois dans le staging, on garde la dernière version arrivée.

**Question posée** : combien de vélos disponibles en moyenne par jour, sur les stations en
service (`is_renting = 1`) ? Réponse dans `mart.velib_dispo_jour`, avec la colonne `nb_lignes`
(nombre de relevés utilisés pour le calcul).

### Tâche 1 : vérifier
Quatre règles (`ingest/quality.py`) : `station_id` présent ; `num_bikes_available` et
`num_docks_available` entiers ≥ 0 ; `is_renting` vaut 0 ou 1. Une station qui ne passe pas va
dans `staging.velib_rejets` avec la raison, sans rien jeter.
Démonstration : `python demo_rejets.py` envoie 4 fausses stations, une par règle. Résultat
`(0, 0, 4)` à chaque lancement, et 4 lignes seulement dans `velib_rejets` (une relance ne
rejette pas deux fois la même station).

### Tâche 2 : ranger
Table `integration.velib_station_etat` avec colonnes typées et contrainte
`UNIQUE (station_id, last_reported_at)`. Droit donné par `staging` :
`GRANT SELECT ON velib_raw TO integration`. Transformation : `sql/010_transform_integration.sql`
(MERGE, dernière version de chaque clé). 1er lancement : 7649 lignes fusionnées ;
2e lancement : 0.

### Tâche 3 : répondre
Table `mart.velib_dispo_jour`. Droit donné par `integration` :
`GRANT SELECT ON velib_station_etat TO mart`. Transformation : `sql/030_transform_mart.sql`
(DELETE des jours qui ne sont plus dans le résultat, puis MERGE). 2e lancement : 0 supprimée,
0 fusionnée. Les stations rejetées à la tâche 1 n'apparaissent pas :
`SELECT count(*) FROM integration.velib_station_etat WHERE station_id IN (900000002, 900000003, 900000004)` = 0.

Contrôle du total : `sum(nb_lignes)` = 7617 = `count(*)` des relevés d'`integration` avec
`is_renting = 1`.

Résultat :

| jour | velos_moyens | bornes_moyennes | nb_lignes |
|---|---|---|---|
| 04/12/26 | 0 | 21 | 1 |
| 05/12/26 | 13,08 | 18,36 | 3111 |
| 14/12/26 | 12,88 | 18,51 | 3003 |
| 15/12/26 | 12,78 | 18,67 | 1502 |

Le 4 décembre n'a qu'une ligne : une station en service dont le dernier relevé date de ce
jour-là. Les jours sont ceux du `last_reported` des stations (UTC), pas ceux des lancements.

### Tout relancer dans l'ordre
1. `docker start oracle-free`
2. Scripts SQL du dépôt `m1-sql`, dans SQL Developer, avec la bonne connexion :
   - `000_create_schemas.sql` : admin
   - `001_init_staging.sql`, `002_rejets.sql`, `004_grants_integration.sql` : staging
   - `003_integration.sql`, `021_grants_mart.sql` : integration
   - `020_mart.sql` : mart
3. Ingestion : `python -m ingest.velib`
4. Transformations : `010_transform_integration.sql` sur integration, puis
   `030_transform_mart.sql` sur mart
5. Tests : `python -m pytest tests -v`