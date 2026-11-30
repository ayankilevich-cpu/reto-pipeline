-- Ministerio del Interior. Revisar estos valores con los informes antes de ejecutar.
-- Hechos conocidos: capítulo 2 del informe de 2019, columna de delitos de 2018
-- (1.476) y de 2019 (1.598), sin infracciones administrativas ni otros incidentes.
-- El informe de 2020 confirma la cifra de 2019. El de 2018 incluye incidentes.
-- Sexo: capítulo 4 («Detenciones / investigados según sexo») de 2018, 2019 y 2020.
-- Edad y esclarecimiento ya coinciden y quedan fuera de la corrección.
BEGIN;

LOCK TABLE delitos.fact_crime_totals_minint, delitos.fact_investigaciones_sexo_minint
    IN SHARE ROW EXCLUSIVE MODE;

CREATE TEMP TABLE correccion_hechos (
    year integer, motivo text, anterior integer, oficial integer,
    PRIMARY KEY (year, motivo)
) ON COMMIT DROP;

INSERT INTO correccion_hechos VALUES
    (2018, 'ANTIGITANISMO', 5, 0),
    (2018, 'ANTISEMITISMO', 8, 8),
    (2018, 'APOROFOBIA', 69, 14),
    (2018, 'DISCAPACIDAD', 585, 25),
    (2018, 'DISCRIM_ENFERMEDAD', 8, 8),
    (2018, 'DISCRIM_GENERACIONAL', 69, 16),
    (2018, 'DISCRIM_SEXO_GENERO', 515, 69),
    (2018, 'IDEOLOGIA', 26, 585),
    (2018, 'ORI_SEX_IDENT_GEN', 16, 256),
    (2018, 'RACISMO_XENOFOBIA', 12, 426),
    (2018, 'RELIGION', 256, 69),
    (2019, 'ANTIGITANISMO', 12, 14),
    (2019, 'ANTISEMITISMO', 14, 5),
    (2019, 'APOROFOBIA', 25, 12),
    (2019, 'DISCAPACIDAD', 69, 26),
    (2019, 'DISCRIM_ENFERMEDAD', 14, 8),
    (2019, 'DISCRIM_GENERACIONAL', 9, 9),
    (2019, 'DISCRIM_SEXO_GENERO', 596, 69),
    (2019, 'IDEOLOGIA', 278, 596),
    (2019, 'ORI_SEX_IDENT_GEN', 8, 278),
    (2019, 'RACISMO_XENOFOBIA', 66, 515),
    (2019, 'RELIGION', 426, 66);

CREATE TEMP TABLE correccion_sexo (
    year integer, motivo text, hombres_antes integer, mujeres_antes integer,
    hombres_oficial integer, mujeres_oficial integer,
    PRIMARY KEY (year, motivo)
) ON COMMIT DROP;

INSERT INTO correccion_sexo VALUES
    (2018, 'ANTISEMITISMO', 2, 1, 2, 1),
    (2018, 'APOROFOBIA', 21, 0, 21, 0),
    (2018, 'DISCAPACIDAD', 11, 4, 11, 4),
    (2018, 'DISCRIM_ENFERMEDAD', 0, 0, 0, 1),
    (2018, 'DISCRIM_GENERACIONAL', 3, 4, 3, 4),
    (2018, 'DISCRIM_SEXO_GENERO', 49, 4, 49, 4),
    (2018, 'IDEOLOGIA', 112, 21, 112, 21),
    (2018, 'ORI_SEX_IDENT_GEN', 94, 11, 94, 11),
    (2018, 'RACISMO_XENOFOBIA', 156, 38, 156, 38),
    (2018, 'RELIGION', 15, 1, 15, 1),
    (2019, 'ANTIGITANISMO', 0, 0, 2, 1),
    (2019, 'ANTISEMITISMO', 0, 0, 0, 0),
    (2019, 'APOROFOBIA', 13, 2, 13, 2),
    (2019, 'DISCAPACIDAD', 12, 3, 12, 3),
    (2019, 'DISCRIM_ENFERMEDAD', 2, 1, 0, 0),
    (2019, 'DISCRIM_GENERACIONAL', 3, 1, 3, 1),
    (2019, 'DISCRIM_SEXO_GENERO', 33, 3, 33, 3),
    (2019, 'IDEOLOGIA', 143, 21, 143, 21),
    (2019, 'ORI_SEX_IDENT_GEN', 116, 21, 116, 21),
    (2019, 'RACISMO_XENOFOBIA', 150, 44, 150, 44),
    (2019, 'RELIGION', 18, 4, 18, 4),
    (2020, 'ANTIGITANISMO', 2, 0, 5, 0),
    (2020, 'ANTISEMITISMO', 0, 0, 0, 0),
    (2020, 'APOROFOBIA', 8, 4, 8, 4),
    (2020, 'DISCAPACIDAD', 12, 3, 24, 8),
    (2020, 'DISCRIM_ENFERMEDAD', 3, 0, 3, 2),
    (2020, 'DISCRIM_GENERACIONAL', 7, 1, 7, 4),
    (2020, 'DISCRIM_SEXO_GENERO', 33, 3, 33, 4),
    (2020, 'IDEOLOGIA', 127, 18, 127, 18),
    (2020, 'ORI_SEX_IDENT_GEN', 127, 12, 127, 12),
    (2020, 'RACISMO_XENOFOBIA', 156, 59, 156, 59),
    (2020, 'RELIGION', 24, 3, 12, 3);

-- Comprobación previa de todas las filas y de que no han aparecido otros motivos.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM (SELECT * FROM delitos.fact_crime_totals_minint WHERE year IN (2018, 2019)) f
        FULL JOIN correccion_hechos c ON c.year = f.year AND c.motivo = f.bias_motive_code
        WHERE f.crimes_total IS DISTINCT FROM c.anterior
    ) THEN
        RAISE EXCEPTION 'Los hechos conocidos de 2018 o 2019 ya no coinciden con la revisión previa.';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM (SELECT * FROM delitos.fact_investigaciones_sexo_minint WHERE year BETWEEN 2018 AND 2020) f
        FULL JOIN correccion_sexo c ON c.year = f.year AND c.motivo = f.bias_code
        WHERE (f.male, f.female) IS DISTINCT FROM (c.hombres_antes, c.mujeres_antes)
    ) THEN
        RAISE EXCEPTION 'Los recuentos por sexo de 2018 a 2020 ya no coinciden con la revisión previa.';
    END IF;
END $$;

UPDATE delitos.fact_crime_totals_minint f
SET crimes_total = c.oficial
FROM correccion_hechos c
WHERE f.year = c.year AND f.bias_motive_code = c.motivo
  AND f.crimes_total IS DISTINCT FROM c.oficial;

UPDATE delitos.fact_investigaciones_sexo_minint f
SET male = c.hombres_oficial, female = c.mujeres_oficial
FROM correccion_sexo c
WHERE f.year = c.year AND f.bias_code = c.motivo
  AND (f.male, f.female) IS DISTINCT FROM (c.hombres_oficial, c.mujeres_oficial);

-- Comprobación posterior: correspondencia por motivo y suma oficial por año.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM (SELECT * FROM delitos.fact_crime_totals_minint WHERE year IN (2018, 2019)) f
        FULL JOIN correccion_hechos c ON c.year = f.year AND c.motivo = f.bias_motive_code
        WHERE f.crimes_total IS DISTINCT FROM c.oficial
    ) OR EXISTS (
        SELECT 1 FROM (VALUES (2018, 1476), (2019, 1598)) AS e(year, total)
        LEFT JOIN (
            SELECT year, SUM(crimes_total) AS total
            FROM delitos.fact_crime_totals_minint
            GROUP BY year
        ) f USING (year)
        WHERE f.total IS DISTINCT FROM e.total
    ) THEN
        RAISE EXCEPTION 'Los hechos conocidos corregidos no coinciden con los informes.';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM (SELECT * FROM delitos.fact_investigaciones_sexo_minint WHERE year BETWEEN 2018 AND 2020) f
        FULL JOIN correccion_sexo c ON c.year = f.year AND c.motivo = f.bias_code
        WHERE (f.male, f.female) IS DISTINCT FROM (c.hombres_oficial, c.mujeres_oficial)
    ) OR EXISTS (
        SELECT 1 FROM (VALUES (2018, 463, 85), (2019, 490, 100), (2020, 502, 114))
                     AS e(year, hombres, mujeres)
        LEFT JOIN (
            SELECT year, SUM(male) AS hombres, SUM(female) AS mujeres
            FROM delitos.fact_investigaciones_sexo_minint
            GROUP BY year
        ) f USING (year)
        WHERE (f.hombres, f.mujeres) IS DISTINCT FROM (e.hombres, e.mujeres)
    ) THEN
        RAISE EXCEPTION 'Los recuentos por sexo corregidos no coinciden con los informes.';
    END IF;
END $$;

COMMIT;
