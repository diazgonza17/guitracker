# Metabase local setup

Esta guía permite recrear la instalación local de Metabase que se usa para
consultar y mantener los dashboards relacionados con `guitracker`.

La configuración documentada corresponde a la instalación comprobada el
2026-07-26:

| Componente                   | Valor comprobado                                |
| ---------------------------- | ----------------------------------------------- |
| Metabase                     | OSS `v0.58.1`                                   |
| Java                         | Java 21; la PC original usa Oracle JDK `21.0.9` |
| Puerto                       | `3000`                                          |
| Base de aplicación           | PostgreSQL en Neon                              |
| Límite de filas no agregadas | `50000`                                         |
| Límite de filas agregadas    | `50000`                                         |

La versión y los límites se fijan deliberadamente para que otra computadora no
actualice accidentalmente la base de aplicación de Metabase.

## Qué se guarda en cada lugar

Metabase distingue conceptualmente dos bases:

- **Base de aplicación de Metabase:** contiene usuarios de Metabase, preguntas,
  dashboards, colecciones y la configuración de las fuentes de datos. Se
  selecciona al arrancar mediante `MB_DB_CONNECTION_URI`.
- **Base de datos analizada:** contiene los datos que forman los gráficos, entre
  ellos la tabla `prices_snapshots` que actualizan los pipelines de
  `guitracker`.

En esta instalación, ambas funciones están alojadas en Neon. Al iniciar otra
computadora contra la misma base de aplicación se recuperan los usuarios,
dashboards y conexiones ya configurados; no hay que recrear los gráficos.

`guitracker` usa además una variable llamada `DATABASE_URL` para escribir
precios desde Python y GitHub Actions. Esa variable y
`MB_DB_CONNECTION_URI` apuntan al mismo entorno de datos, pero tienen nombres y
formatos distintos y no son intercambiables literalmente.

> Importante: no ejecutar dos instancias locales de Metabase al mismo tiempo
> contra esta base de aplicación. Antes de cambiar de computadora, cerrar
> Metabase en la anterior.

## Secretos que no pertenecen al repositorio

Nunca agregar al repositorio:

- `run-metabase.bat`;
- la URI de conexión de Neon;
- el usuario o la contraseña del rol de Neon;
- `metabase.jar`;
- archivos `metabase.db*`;
- el directorio `plugins/`.

El archivo real `run-metabase.bat` contiene la credencial de Neon y debe
permanecer en una carpeta local fuera del repositorio. No pegar su contenido en
issues, commits, logs o capturas de pantalla.

## Windows

### 1. Crear el directorio local

Crear:

```text
%USERPROFILE%\GONZA\Projects\metabase
```

Todos los comandos siguientes se ejecutan desde esa carpeta.

### 2. Instalar Java 21

Metabase `v0.58` requiere Java 21. La instalación comprobada usa Oracle JDK
`21.0.9`; para una máquina nueva puede usarse una versión actualizada de Java
21, por ejemplo Eclipse Temurin 21.

Después de instalarlo, abrir una nueva terminal y comprobar:

```powershell
java -version
where.exe java
```

La primera salida debe indicar Java `21`. Si aparece otra versión, corregir
`PATH` antes de continuar.

Referencia: [Running the Metabase JAR file][metabase-jar].

### 3. Descargar la misma versión de Metabase

Descargar el JAR OSS de la línea `v0.58.1.x`:

```text
https://downloads.metabase.com/v0.58.1.x/metabase.jar
```

Guardarlo como:

```text
%USERPROFILE%\GONZA\Projects\metabase\metabase.jar
```

La instalación comprobada tiene:

```text
Version: v0.58.1
Size:    531740043 bytes
SHA256:  417097CF042AAB5A0D9F0033EDDC9984D367EF1C0939C1450C3304C0DB9331AF
```

Verificar el archivo:

```powershell
cd "$env:USERPROFILE\GONZA\Projects\metabase"
Get-FileHash .\metabase.jar -Algorithm SHA256
```

Si el enlace `v0.58.1.x` llegara a entregar un hotfix diferente, no arrancarlo
automáticamente contra la base compartida. Usar el JAR ya verificado de otra
computadora o revisar primero el procedimiento de actualización.

### 4. Obtener la conexión de Neon

1. Iniciar sesión en la consola de Neon.
2. Abrir el proyecto y la rama que usa `guitracker`.
3. En **Connect**, seleccionar la base y el rol correctos.
4. Elegir una conexión **directa**, no el host con sufijo `-pooler`.
5. Copiar por separado host, base, rol y contraseña.

Neon presenta normalmente una URI con esta forma:

```text
postgresql://<ROLE>:<PASSWORD>@<HOST>/<DATABASE>?sslmode=require
```

La instalación actual de Metabase utiliza una URI JDBC con esta forma:

```text
jdbc:postgresql://<HOST>:5432/<DATABASE>?user=<ROLE>&password=<PASSWORD>&sslmode=require
```

No copiar la URI de ejemplo: reemplazar todos los marcadores con los datos del
proyecto correcto. Si la contraseña contiene caracteres reservados para URLs,
debe estar codificada para usarse dentro de la URI. Además, dentro de un archivo
`.bat`, cada signo `%` de esa codificación debe escribirse como `%%` para que
`cmd.exe` entregue un `%` literal a Metabase. Por ejemplo, el fragmento URL
`%40` se escribe `%%40` en `run-metabase.bat`.

Neon recomienda conexiones directas para herramientas que realizan migraciones
de esquema; Metabase puede migrar su base de aplicación al iniciar una nueva
versión. Véase [Connection pooling en Neon][neon-pooling].

### 5. Crear `run-metabase.bat`

Crear `%USERPROFILE%\GONZA\Projects\metabase\run-metabase.bat` con el siguiente
contenido y completar únicamente la URI:

```bat
@echo off
setlocal
cd /d "%~dp0"

set "MB_DB_TYPE=postgres"
set "MB_DB_CONNECTION_URI=jdbc:postgresql://<HOST>:5432/<DATABASE>?user=<ROLE>&password=<PASSWORD>&sslmode=require"

set "MB_UNAGGREGATED_QUERY_ROW_LIMIT=50000"
set "MB_AGGREGATED_QUERY_ROW_LIMIT=50000"

set "MB_JETTY_HOST=127.0.0.1"
set "MB_JETTY_PORT=3000"

java --add-opens java.base/java.nio=ALL-UNNAMED -jar metabase.jar

pause
endlocal
```

`MB_JETTY_HOST=127.0.0.1` es una mejora deliberada respecto del archivo
original: garantiza que Metabase solo acepte conexiones desde la propia PC. Sin
esa variable, la instalación comprobada escuchaba en `0.0.0.0:3000` y podía
quedar accesible desde la red local si el firewall permitía Java.

Metabase documenta las variables de la base de aplicación en
[Configuring the Metabase application database][metabase-app-db].

### 6. Iniciar Metabase

Cerrar cualquier otra instancia que esté usando la misma base de aplicación y
luego:

```powershell
cd "$env:USERPROFILE\GONZA\Projects\metabase"
.\run-metabase.bat
```

Esperar hasta que la consola indique que la inicialización terminó y abrir:

```text
http://localhost:3000
```

También se puede comprobar el estado sin iniciar sesión:

```powershell
Invoke-RestMethod http://localhost:3000/api/health
(Invoke-RestMethod http://localhost:3000/api/session/properties).version
```

La segunda orden debe informar el tag `v0.58.1`.

Si aparece el asistente de configuración inicial en lugar del login existente,
**cerrar Metabase sin completar el asistente**. Eso indica que la URI apunta a
una base vacía o incorrecta.

### 7. Verificar la instalación recuperada

Después de iniciar sesión:

1. comprobar que aparecen las colecciones y dashboards existentes;
2. abrir al menos un gráfico relacionado con `prices_snapshots`;
3. comprobar que muestra datos recientes;
4. editar una pregunta de prueba solo si es necesario y evitar guardar cambios
   hasta confirmar que es la instancia correcta;
5. cerrar Metabase con `Ctrl+C` en la consola.

No es necesario clonar `guitracker`, instalar Python ni ejecutar sus pipelines
para abrir Metabase. El repositorio solo es necesario si además se quieren
actualizar manualmente los datos.

## Archivos H2 encontrados en la PC original

La carpeta original contiene:

```text
metabase.db.mv.db
metabase.db.mv.db.backup
metabase.db.trace.db
```

No son la base de aplicación activa: `run-metabase.bat` fija
`MB_DB_TYPE=postgres` y `MB_DB_CONNECTION_URI`, por lo que Metabase usa Neon.
Parecen restos de una instalación local anterior.

No copiarlos a una computadora nueva y no configurar `MB_DB_TYPE=h2`. Se pueden
conservar como archivo histórico hasta comprobar que Neon contiene todos los
dashboards esperados.

El directorio `plugins/` es creado por Metabase para sus drivers. PostgreSQL
está soportado por Metabase; no debería ser necesario copiar ese directorio a
una instalación nueva salvo que se haya añadido manualmente un driver externo.

## Actualizaciones y copias de seguridad

No reemplazar `metabase.jar` por `latest` como parte del setup.

Antes de actualizar Metabase:

1. detener todas las instancias;
2. crear una copia de seguridad o una rama de recuperación en Neon;
3. registrar la versión y SHA256 actuales;
4. leer las notas de la versión destino;
5. arrancar una sola instancia con el JAR nuevo;
6. verificar dashboards y consultas antes de actualizar otras computadoras.

Metabase ejecuta migraciones sobre su base de aplicación. Una versión anterior
puede dejar de funcionar después de que una versión nueva migre esa base. La
documentación oficial recomienda respaldar la base de aplicación antes de cada
actualización: [Upgrading Metabase][metabase-upgrade].

Como en esta instalación Neon también contiene los datos de `guitracker`, la
copia de seguridad debe cubrir tanto las tablas de Metabase como
`prices_snapshots`.

## Solución de problemas

### Aparece el asistente inicial

La URI no apunta a la base de aplicación existente. Detener Metabase y comprobar
proyecto, rama, base y rol en Neon.

### Error de autenticación o conexión PostgreSQL

- comprobar que el rol y contraseña no fueron rotados;
- comprobar que la URI comienza con `jdbc:postgresql://`;
- comprobar `sslmode=require`;
- comprobar que los caracteres reservados de la contraseña estén codificados;
- comprobar que Neon no esté suspendido o sin capacidad disponible.

### `java` no se reconoce o aparece `UnsupportedClassVersionError`

Reabrir la terminal y comprobar que `java -version` usa Java 21.

### El puerto 3000 ya está ocupado

```powershell
netstat -ano | findstr :3000
```

Normalmente significa que Metabase ya está ejecutándose. No iniciar una segunda
instancia.

### Los dashboards existen pero no muestran datos

La base de aplicación se recuperó correctamente, pero puede fallar la conexión
de datos guardada en Metabase o puede no haberse ejecutado recientemente el
pipeline de `guitracker`. Revisar primero la fecha máxima de
`prices_snapshots` y luego los workflows de GitHub Actions.

### Solo funciona `localhost`

Es el comportamiento esperado porque `MB_JETTY_HOST=127.0.0.1`. Esta guía no
expone la interfaz de Metabase a la LAN ni a Internet.

## macOS

> Pendiente de completar y validar desde un dispositivo macOS.

[metabase-jar]: https://www.metabase.com/docs/v0.58/installation-and-operation/running-the-metabase-jar-file
[metabase-app-db]: https://www.metabase.com/docs/v0.58/installation-and-operation/configuring-application-database
[metabase-upgrade]: https://www.metabase.com/docs/v0.58/installation-and-operation/upgrading-metabase
[neon-pooling]: https://neon.com/docs/connect/connection-pooling
