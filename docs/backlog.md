# Pendientes a futuro

Registrado el 22/12/2026. Son ideas, no decisiones de implementación. Sirven como punto de partida para una persona o un agente. No incluir acá montos, saldos ni datos de conexión, porque el repositorio es público.

## Actualizar las cantidades sin entrar a Neon

**Problema.** Los precios se cargan solos. Las cantidades de cada activo se escriben a mano, fila por fila, en las tablas de Neon. Se actualizan cuando el dueño se acuerda, así que la evolución diaria queda incompleta en Metabase.

**Resultado buscado.** Consultar la base y actualizar cantidades de forma rápida, desde un agente, un script o una persona.

| Etapa | Qué incluye | Se da por cumplida cuando |
| --- | --- | --- |
| 0. Conocer la base | Versionar el esquema, sin datos. Separar tablas que se cargan a mano de vistas calculadas | Se puede recrear una base vacía y de prueba desde el repositorio |
| 1. Consultar | API local con GET para activos, cantidades, precios y evolución | Un agente responde una pregunta sobre la cartera sin conocer la clave de la base |
| 2. Cargar | POST que recibe una lista de valores, muestra las diferencias y guarda solo lo que cambió | Repetir el mismo pedido no duplica ni modifica filas |
| 3. Pantalla simple | Formulario con los valores actuales, para editar y confirmar | Se actualiza toda la cartera sin abrir Neon |
| 4. Recuperar de las plataformas | Investigar por plataforma si hay API oficial, MCP, exportación o solo web | Hay una tabla con la opción elegida, permisos y riesgos de cada una |
| 5. Carga diaria | Proceso al final del día que guarda las cantidades que cambiaron | Metabase refleja la evolución diaria y se nota si un día falló |

La prioridad de corto plazo son las etapas 0 a 2. La 3 puede ser una página local mínima.

### Consulta directa de solo lectura

Pedido del 30/12/2026. Además de la API, un agente tiene que poder consultar la base directamente, sin escribir. Primero desde Claude y después desde Codex. Las cargas pasan solo por la API.

Propuesta, un usuario de Postgres con permiso de lectura sobre las tablas propias y sin acceso a las internas de Metabase. Falta investigar qué conector usar con cada proveedor. Se da por cumplida cuando una consulta responde y un intento de escritura falla.

### Estado de la etapa 0

En pausa desde el 23/12/2026, a pedido del dueño. Para retomar, correr `db/describe_schema.sql` en el SQL Editor de Neon. Lee solo el catálogo de Postgres, sin filas. Todavía no se probó contra ninguna base. Después revisar que el resultado no tenga datos privados, escribir `db/schema.sql` y recrear una base vacía de prueba.

### Seguridad mínima

- La API escucha solo en la propia PC y pide una clave local. La conexión a la base queda en una variable de entorno.
- Usar un usuario de base de solo lectura para consultar y otro limitado a la tabla de cantidades para cargar.
- El POST muestra el cambio antes de guardarlo y deja registro del valor anterior.
- En las plataformas usar únicamente permisos de lectura, sin operar ni transferir.
- Los registros de GitHub Actions de un repositorio público son visibles. Una carga diaria de cantidades no debe imprimirlas ni guardarlas como artefacto. Evaluar correrla en la PC o en un repositorio privado.

### A tener en cuenta

- `utils/prices.py` ya compara contra la base y guarda solo diferencias. Revisar si sirve el mismo enfoque.
- Si solo se guardan cambios, registrar también que la revisión diaria se hizo. Sin eso no se distingue "no cambió" de "no se pudo consultar".
- Separar cantidad de valor. Un fondo puede cambiar de valor sin que cambien las cuotapartes.

### Por definir

1. ¿Qué tablas y columnas se cargan hoy a mano? El esquema no está en el repositorio.
2. ¿Qué plataformas y activos se actualizan más seguido?
3. ¿Se corrige el valor del día o se conserva cada carga?

### Para evaluar a un agente

Usar una base de prueba con datos inventados. Casos mínimos: consulta correcta, carga con un cambio, carga repetida sin cambios, activo inexistente y un intento de escribir en una vista o tabla no permitida.
