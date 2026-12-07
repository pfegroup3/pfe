USE CATALOG IDENTIFIER(:catalog);

-- Vue : dernière version de chaque article (utilisée par le job d'enrichissement)
CREATE OR REPLACE VIEW vault.v_article_latest AS
SELECT * EXCEPT (rn) FROM (
  SELECT *, row_number() OVER (PARTITION BY hk_article ORDER BY updated_utc DESC, load_ts DESC) rn
  FROM vault.sat_article_content
) WHERE rn = 1;