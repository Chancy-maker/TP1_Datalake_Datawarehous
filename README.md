# Airline Loyalty Program — Pipeline Data (Raw → Silver → Gold → Dashboard)

Pipeline entièrement automatisé, architecture medallion (raw / silver / gold),
répondant aux 3 insights métier sur la campagne **"2018 Promotion"** du
programme de fidélité aérien :

1. Impact sur les inscriptions au programme (brutes / nettes)
2. Profils démographiques les plus réceptifs à la campagne
3. Impact sur les vols réservés durant l'été

## Architecture

```
CSV bruts (./data)
      │
      ▼
[ingestion]  ──►  Postgres schema "raw"        (brut, tel quel, sans transformation)
                        │
                        ▼
                 [spark-silver]   (connecté à spark://spark-master:7077)
                   nettoyage, dédoublonnage, typage, validation
                        │
                        ▼
                 Postgres schema "silver"       (données propres et fiables)
                        │
                        ▼
                  [spark-gold]    (connecté à spark://spark-master:7077)
                   agrégations métier (les 3 insights)
                        │
                        ▼
                 Postgres schema "gold"         (tables prêtes pour le dashboard)
                        │
                        ▼
                  [dashboard]  Streamlit  (http://localhost:8501)
```

Tout s'enchaîne automatiquement via `depends_on` (avec conditions
`service_healthy` / `service_completed_successfully`) : pas d'orchestrateur
type Airflow nécessaire, il n'y a pas de récurrence ni de DAG complexe ici.
`spark-silver` et `spark-gold` réutilisent la même image Docker
(`./spark-job`) ; seul le script soumis à `spark-submit` change (paramètre
`command:` dans `docker-compose.yml`).

## Prérequis

- Docker + Docker Compose v2 (supportant `depends_on.condition:
  service_completed_successfully`, disponible depuis Docker Compose 2.20+)

## Lancer le pipeline

1. Placez les 4 CSV bruts du dataset dans le dossier `./data` à la racine du
   repo (ils ne sont pas commités, voir `.gitignore`) :
   - `Customer Flight Activity.csv`
   - `Customer Loyalty History.csv`
   - `Calendar.csv`
   - `Airline Loyalty Data Dictionary.csv`

2. Lancez tout le pipeline en une seule commande :

```bash
docker compose up --build
```

3. Une fois tous les conteneurs terminés (ingestion, puis spark-silver, puis
   spark-gold s'exécutent et se terminent automatiquement, dans cet ordre),
   le dashboard est disponible sur **http://localhost:8501**

   L'UI du cluster Spark est disponible sur **http://localhost:8080** pendant
   l'exécution des jobs.

Pour utiliser un autre dossier de données :

```bash
DATA_PATH=/chemin/vers/mes/csv docker compose up --build
```

## Détail des couches

### Raw (`ingestion/`)

Lit les CSV depuis `./data`, les charge **tels quels** (mêmes colonnes,
mêmes valeurs, aucune transformation) dans `raw.customer_flight_activity`,
`raw.customer_loyalty_history`, `raw.calendar` sur Postgres, via un `COPY`
natif (rapide même sur de gros volumes). C'est la seule étape qui touche aux
fichiers bruts.

### Silver (`spark-job/silver_job.py`)

Se connecte à `spark://spark-master:7077`, lit `raw.*`, applique des règles
de nettoyage et de validation explicites, écrit `silver.*`. Chaque règle est
comptabilisée et publiée dans `gold.data_quality_report` (visible dans
l'onglet "Qualité des données" du dashboard).

Règles appliquées :

**`customer_loyalty_history`**
- suppression des lignes sans clé (`loyalty_number` NULL)
- déduplication sur `loyalty_number` (une ligne par membre)
- nettoyage des chaînes de caractères (`trim`), code postal normalisé en majuscules
- typage strict (`salary`/`clv` en double, années/mois en entier)
- **salaires négatifs → NULL** (valeurs aberrantes connues de ce dataset)
- **CLV négative → NULL**
- **dates de résiliation antérieures à la date d'inscription → corrigées**
  (résiliation invalidée, le membre est considéré actif)
- ajout d'un flag `is_active`

**`customer_flight_activity`**
- suppression des lignes sans clé (`loyalty_number`/`year`/`month` NULL)
- déduplication des lignes strictement identiques
- typage strict (entier/double)
- suppression des lignes avec `month` hors 1-12 ou `year` hors plage plausible (2000-2035)
- **valeurs négatives** (vols, distance, points) **→ ramenées à 0**
- **suppression des lignes orphelines** (`loyalty_number` absent de `silver.customer_loyalty_history` — intégrité référentielle)

**`calendar`**
- déduplication sur `Date`
- typage en date

### Gold (`spark-job/gold_job.py`)

Se connecte à `spark://spark-master:7077`, lit `silver.*` (données propres),
calcule les tables d'analyse, les écrit dans `gold.*` :
- `enrollment_gross_net_by_month`, `enrollment_gross_by_year_type`,
  `enrollment_2018_churn_by_type` → insight 1
- `demographic_adoption_2018` → insight 2
- `summer_flights_by_year_type`, `summer_flights_by_year_overall` →
  insight 3
- `data_quality_report` (écrite par `spark-silver`, exposée en `gold` pour
  simplifier la lecture côté dashboard)

### Dashboard (`dashboard/app.py`)

App Streamlit à 4 onglets (un par insight + un onglet qualité des données),
lit uniquement le schema `gold`.

## Hypothèses méthodologiques

- La "campagne" correspond aux inscriptions avec `Enrollment Type =
  "2018 Promotion"`.
- "Été" = juin, juillet, août.
- `net_new_members` par mois = inscriptions brutes du mois − résiliations du
  mois (toutes cohortes confondues) ; `cumulative_net_members` en est la
  somme cumulée, pour visualiser la croissance nette du portefeuille.
- `promotion_lift` (onglet 2) = part d'un profil parmi les inscrits promo
  2018 ÷ part de ce même profil parmi les inscrits standard 2018. Une valeur
  > 1 indique une sur-représentation dans la campagne.
- Les règles de nettoyage (salaires/CLV négatifs, dates incohérentes,
  valeurs négatives sur les métriques de vol) reflètent des anomalies
  identifiées dans ce dataset ; elles sont documentées et comptabilisées
  plutôt que silencieusement appliquées.

## Relancer une analyse à jour

```bash
docker compose up --build ingestion spark-silver spark-gold dashboard
```

## Nettoyage

```bash
docker compose down -v
```
