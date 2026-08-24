-- Architecture en couches (medallion) :
-- raw    : données brutes telles qu'ingérées depuis les CSV, sans transformation
-- silver : données nettoyées, dédupliquées, typées, validées (Spark)
-- gold   : agrégations métier prêtes pour le dashboard (Spark)
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
