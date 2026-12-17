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
## TP 4 : orchestrer le pipeline avec Airflow

DAG `pipeline_velib` (`dags/pipeline_velib.py`), `@daily`, `catchup=False`,
`max_active_runs=1` : sensor Oracle (mode reschedule) → `extraire` →
`valider` → `charger_staging` → branche « y a-t-il des données ? » →
`transformer_integration` → `construire_mart`, ou `rien_a_charger` →
`rapport`. Aucune logique métier dans le DAG : les tâches appellent
`ingest/velib.py` et `transform/velib.py` avec l'intervalle logique
(`data_interval_start/end`), jamais l'heure courante. XCom ne transporte
que le chemin du fichier extrait et les compteurs.

**Source non rejouable** : l'API Vélib' ne prend pas de paramètre de date,
elle renvoie l'état actuel des stations. L'intervalle sert donc à la trace
(logs, nom de fichier, run_id) ; un backfill ne peut pas recréer l'état
d'un jour passé, il retraite ce qui est en staging. Les transformations
sont idempotentes (MERGE sur clé métier) : relancer un run ou un backfill
n'ajoute aucune ligne, c'est ce que montrent les démos ci-dessous.

**Configuration** : Variable Airflow `velib_config` (JSON, clé `url`),
Variable `simulate_failure` (`true`/`false`, démo de panne). Identifiants
Oracle dans l'environnement du compose : `DB_USER/DB_PASSWORD/DB_DSN`
(staging), `INTEGRATION_DB_USER/INTEGRATION_DB_PASSWORD`,
`MART_DB_USER/MART_DB_PASSWORD`. Jamais dans le code ni dans Git.

**Lancer Airflow** (compose dans `airflow/`, adapté du compose officiel
Apache Airflow, LocalExecutor) :

```bash
cd airflow
cp .env.example .env
docker compose up airflow-init   # base, utilisateur airflow/airflow, Variables, Connection
docker compose up -d
docker compose ps                # 4 conteneurs healthy
```

Interface : http://localhost:8080 (`airflow` / `airflow`). Le compose
monte `../dags` dans `/opt/airflow/dags/m1` et le dépôt dans
`/opt/m1-ingestion` (`PYTHONPATH`), lit les identifiants Oracle depuis
`../.env` avec `DB_DSN=host.docker.internal:1521/FREEPDB1`, et crée à
l'init les Variables `simulate_failure` / `velib_config` et la
Connection `oracle_staging`.

**Fiabilité, choix justifiés** : `retries=3` (une panne réseau ou Oracle
passagère se résorbe en quelques minutes ; 10 retries retarderaient
l'alerte sans rien réparer), `retry_delay=30 s` avec backoff exponentiel
plafonné à 10 min (ne pas marteler une API ou une base déjà en peine),
`execution_timeout=15 min` par tâche (l'extraction prend quelques
secondes, 15 min signale un vrai blocage), `dagrun_timeout=1 h`,
sensor en `reschedule` (ne bloque pas un worker en attendant Oracle).
`on_failure_callback` écrit une ligne par échec dans `data/alertes.log`
(horodatage, DAG, tâche, run, essai, exception).

### Démonstrations (à compléter sur la machine, captures + logs)

1. **Run manuel tout vert** (17/12/2026, run
   `manual__2026-12-17T22:02:39+00:00`, 15 s) : toutes les tâches en
   succès, `rien_a_charger` en *skipped*. Logs du rapport :

   ```
   rapport run, intervalle [2026-12-17 22:01:12+00:00, 2026-12-17 22:01:12+00:00[ :
   {'compteurs': {'doublons': 23, 'inserees': 1502, 'rejetees': 0},
    'lignes_integration_total': 12148, 'jours_mart_total': 6}
   ```

   Puis Clear sur `charger_staging` (aval inclus) : le chargement
   repart sur le même fichier, 0 insérée, la branche part vers
   `rien_a_charger` (succès), `transformer_integration` et
   `construire_mart` en *skipped*, rapport en succès. [capture à joindre]
2. **Panne** (17/12/2026, intervalle logique 2026-12-15) :
   `simulate_failure=true`, run déclenché à 22:41 UTC. `extraire`
   échoue, 3 retries avec backoff (30 s, 60 s, 120 s), échec propre
   à 22:45:55 UTC, aval en `upstream_failed`, ligne d'alerte :

   ```
   2026-12-17T22:45:55+00:00 dag=pipeline_velib tache=extraire
   run=manual__2026-12-17T22:41:13+00:00 essai=4
   exception=RuntimeError('Panne simulée (Variable simulate_failure = true)')
   ```

   Retour à `false`, Clear sur `extraire` (aval inclus) : reprise sur
   le même intervalle logique, run terminé en succès à 22:51:56 UTC,
   branche `rien_a_charger` (données du jour déjà chargées).
3. **Backfill 7 jours** (17/12/2026, 2026-12-10 → 2026-12-16) :
   `airflow backfill create --dag-id pipeline_velib --from-date
   2026-12-10 --to-date 2026-12-16`. Compteurs integration / mart :
   avant **13783 / 6**, après **13907 / 6** (mesures Vélib fraîches
   du moment, la source n'étant pas rejouable), après relance du même
   backfill **13907 / 6, inchangés** : zéro doublon.

Question PostgreSQL du sujet : le backfill du 5 décembre relit
`updated_at` entre le 5 et le 6. Une commande créée le 5 et modifiée le 8
apparaît dans le run du 5 (création) et dans celui du 8 (modification) ;
en integration, le MERGE sur la clé métier ne garde qu'une ligne, la
version la plus récente. C'est pour ça que la clé du MERGE doit être
complète : sinon chaque run ajoute sa copie.

### Runbook : le DAG a échoué cette nuit, que faire ?

1. Ouvrir le run dans l'interface, vue Graph : quelle tâche est rouge ?
   Lire ses logs (dernière tentative) et `data/alertes.log`.
2. `oracle_disponible` en échec : Oracle est arrêté ou injoignable.
   `docker start oracle-free`, vérifier `DB_DSN` (`host.docker.internal`
   depuis le conteneur), puis Clear sur le sensor.
3. `extraire` en échec : API Vélib' injoignable ou `simulate_failure`
   restée à `true` (Admin → Variables). Corriger, puis Clear sur
   `extraire` : l'aval repart avec le même intervalle logique.
4. `charger_staging` / transformations en échec : lire l'erreur Oracle
   (ORA-xxxxx). Ne pas relancer en boucle si c'est une contrainte ou un
   droit manquant : corriger la cause d'abord, sinon Clear ne fera que
   rééchouer. Les doublons, eux, ne sont pas une erreur : 0 insérée
   veut dire que le run avait déjà chargé.
5. Quand ne pas relancer : si les compteurs du rapport sont cohérents
   et que seule une tâche aval a échoué après le chargement, Clear
   uniquement cette tâche, pas tout le DAG, pour ne pas réextraire un
   état plus récent que l'intervalle du run.
