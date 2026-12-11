-- Step 3 - gold tables with Trino, from the silver Iceberg table registered in Polaris.
-- Run with: uv run python src/03_gold_trino.py   (each statement is separated by a line with ';')
-- Upset: the player with the worse ATP ranking (larger number) wins the match.
-- ci95_pct: half-width of the 95 % confidence interval of the upset rate (normal approximation).

CREATE SCHEMA IF NOT EXISTS lakehouse.tennis
;
DROP TABLE IF EXISTS lakehouse.tennis.gold_upsets_by_surface
;
CREATE TABLE lakehouse.tennis.gold_upsets_by_surface AS
SELECT
    surface,
    count(*)                                                      AS matches,
    count_if(is_upset)                                            AS upsets,
    round(100.0 * count_if(is_upset) / count(*), 2)               AS upset_rate_pct,
    round(100 * 1.96 * sqrt((1.0 * count_if(is_upset) / count(*))
          * (1 - 1.0 * count_if(is_upset) / count(*)) / count(*)), 2) AS ci95_pct,
    round(avg(rank_gap) FILTER (WHERE is_upset), 1)               AS avg_rank_gap_of_upsets
FROM lakehouse.tennis.silver_matches
GROUP BY surface
;
DROP TABLE IF EXISTS lakehouse.tennis.gold_upsets_by_surface_season
;
CREATE TABLE lakehouse.tennis.gold_upsets_by_surface_season AS
SELECT
    season,
    surface,
    count(*)                                        AS matches,
    count_if(is_upset)                              AS upsets,
    round(100.0 * count_if(is_upset) / count(*), 2) AS upset_rate_pct
FROM lakehouse.tennis.silver_matches
GROUP BY season, surface
;
DROP TABLE IF EXISTS lakehouse.tennis.gold_upsets_by_surface_level
;
-- Confounder: Grand Slams are played in best of 5 sets, which favours the better player
CREATE TABLE lakehouse.tennis.gold_upsets_by_surface_level AS
SELECT
    CASE tourney_level
        WHEN 'G' THEN 'Grand Slam'
        WHEN 'M' THEN 'Masters 1000'
        WHEN 'A' THEN 'ATP 250/500'
        WHEN 'F' THEN 'Tour Finals'
        ELSE 'Other'
    END                                             AS level,
    best_of,
    surface,
    count(*)                                        AS matches,
    count_if(is_upset)                              AS upsets,
    round(100.0 * count_if(is_upset) / count(*), 2) AS upset_rate_pct
FROM lakehouse.tennis.silver_matches
GROUP BY 1, 2, 3
;
