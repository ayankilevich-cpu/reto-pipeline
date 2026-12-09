-- Rollback de 20261215_test_modelo_x.sql
-- Solo borra las tablas del test. No toca gold_dataset ni otras tablas.
BEGIN;
DROP TABLE IF EXISTS processed.anotacion_test_x;
DROP TABLE IF EXISTS processed.muestra_test_x;
COMMIT;
