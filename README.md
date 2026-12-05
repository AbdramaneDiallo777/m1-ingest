\# TP1 – Ingestion Vélib' (dépôt Python)



\*\*Nom :\*\* Abdramane Diallo



Le squelette SQL est dans le dépôt `m1-sql` : https://github.com/AbdramaneDiallo777/m1-sql



\## Lancer le script



&#x20;   python ingest\_velib.py



Les identifiants de connexion sont lus dans un fichier `.env` (non commité).



\## Trois lancements



&#x20;   run eafd948d8768477183e86c161098cb9c : 1525 insérées, 0 doublons

&#x20;   run ff0270a9e600485d8d64bbae8e8a10c0 : 262 insérées, 1263 doublons

&#x20;   run a6c677ac14684907930f45081e5f8ab7 : 0 insérées, 1525 doublons



Le 2e lancement a des lignes nouvelles car 262 stations ont changé (vélos ou bornes) entre les deux appels : leur hash est différent. Le staging accumule les versions.



Requête de contrôle :



&#x20;   SELECT run\_id, count(\*) AS lignes, min(ingested\_at) AS debut

&#x20;   FROM velib\_raw GROUP BY run\_id ORDER BY debut;



Résultat : 1525 lignes pour le 1er run, 262 pour le 2e. Le 3e run n'apparaît pas : il n'a rien inséré.



Total en base après ces trois lancements : 1787 lignes.



\## Partie 3.2 : la panne



\- \*\*Le script a-t-il planté ?\*\* Oui : `requests.exceptions.ConnectionError` (nom d'hôte introuvable) dans `fetch()`, avant l'ouverture de la connexion Oracle.

\- \*\*Qu'y a-t-il en base pour ce run\_id ?\*\* Rien : le `count(\*)` est resté à 1787, car le plantage a eu lieu avant toute insertion.

\- \*\*Demain matin ?\*\* Je teste l'URL dans le navigateur pour savoir si la panne vient du réseau ou de l'API, puis je relance. Rien n'ayant été écrit, relancer est sans risque : les doublons sont rejetés.

\- \*\*Après remise de l'URL :\*\* run e67b4c2067ec4cd9b11b5ce03331c41b : 1505 insérées, 20 doublons, soit 3292 lignes au total.

