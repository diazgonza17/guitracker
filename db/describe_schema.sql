-- Describe la estructura de la base en una sola celda de texto, para copiarla.
-- Solo lee el catálogo de Postgres: no lee filas de ninguna tabla ni modifica nada.
-- Las tablas propias de Metabase salen solo por nombre, al final.
-- Revisar el resultado antes de versionarlo: una vista puede tener valores escritos a mano.
WITH obj AS (
  SELECT c.oid, c.relkind::text AS tipo, n.nspname || '.' || c.relname AS nombre,
    c.relname ~ '^(metabase_|core_|report_|qrtz_|databasechangelog|dashboard|permissions|pulse|query|notification|collection|sandboxes|search_index|remote_sync|transform|model_index|moderation_|native_query_|cache_config|cloud_migration|login_history|view_log|audit_log|recent_views|task_history|timeline|parameter_card|persisted_info|data_permissions|application_permissions|field_usage|table_privileges|user_parameter_value|user_key_value|bookmark_ordering|card_bookmark|card_label|channel|api_key|auth_identity|connection_impersonations|http_action|implicit_action)'
    OR c.relname IN ('action','dimension','label','metric','revision','secret','segment','setting','v_alerts','v_audit_log','v_content','v_dashboardcard','v_databases','v_fields','v_group_members','v_query_log','v_subscriptions','v_tables','v_tasks','v_users','v_view_log') AS metabase
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relkind IN ('r','p','v','m') AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
), linea AS (
  SELECT nombre, 0 AS grupo, 0 AS orden,
    CASE WHEN tipo = 'v' THEN 'VISTA ' WHEN tipo = 'm' THEN 'VISTA MATERIALIZADA ' ELSE 'TABLA ' END || nombre AS texto
  FROM obj WHERE NOT metabase
  UNION ALL
  SELECT o.nombre, 1, a.attnum::int,
    '  ' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod)
    || CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END
    || CASE WHEN a.attidentity <> '' THEN ' IDENTITY' ELSE '' END
    || CASE WHEN a.attgenerated <> '' THEN ' GENERATED' ELSE '' END
    || coalesce(' DEFAULT ' || pg_get_expr(d.adbin, d.adrelid), '')
  FROM obj o JOIN pg_attribute a ON a.attrelid = o.oid AND a.attnum > 0 AND NOT a.attisdropped
  LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
  WHERE NOT o.metabase
  UNION ALL
  SELECT o.nombre, 2, 0, '  CONSTRAINT ' || k.conname || ' ' || pg_get_constraintdef(k.oid)
  FROM obj o JOIN pg_constraint k ON k.conrelid = o.oid
  WHERE NOT o.metabase AND k.contype <> 'n'
  UNION ALL
  SELECT o.nombre, 3, 0, '  ' || pg_get_indexdef(i.indexrelid)
  FROM obj o JOIN pg_index i ON i.indrelid = o.oid WHERE NOT o.metabase
  UNION ALL
  SELECT o.nombre, 4, 0, '  ' || pg_get_triggerdef(t.oid)
  FROM obj o JOIN pg_trigger t ON t.tgrelid = o.oid AND NOT t.tgisinternal WHERE NOT o.metabase
  UNION ALL
  SELECT o.nombre, 5, 0, '  DEFINICION ' || pg_get_viewdef(o.oid, true)
  FROM obj o WHERE NOT o.metabase AND o.tipo IN ('v','m')
)
SELECT coalesce((SELECT string_agg(texto, E'\n' ORDER BY nombre, grupo, orden, texto) FROM linea), 'Sin tablas propias')
  || E'\n\nOMITIDAS (Metabase): '
  || coalesce((SELECT string_agg(nombre, ', ' ORDER BY nombre) FROM obj WHERE metabase), 'ninguna') AS estructura;
