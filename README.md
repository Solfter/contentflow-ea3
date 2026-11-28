# ContentFlow: explotación de datos NoSQL (MongoDB Atlas, Apache NiFi y Atlas Charts)

Evaluación Parcial N°3, Forma A · BDY0101 Base de Datos No Relacionales · Sebastián González Pino

Los datos del primer semestre de 2025 de ContentFlow se cargan en MongoDB Atlas, se limpian con Apache NiFi, se transforman con aggregation pipelines y se presentan en el dashboard **ContentFlow – Panel de interacción** de Atlas Charts.

![Arquitectura](informe/arquitectura.png)

## Estructura

```
├── datos/                          JSON del anexo y cargar.js
├── docker-compose.yml              Apache NiFi 1.28.1 y mongosh
├── .env.example                    Variables para NiFi (sin credenciales)
├── nifi/limpieza_reacciones.json   Flujo de NiFi exportado
├── scripts/
│   ├── actualizar.js               Construye las 3 colecciones analíticas
│   └── agregar_reacciones.js       Datos de prueba para la evidencia de automatización
├── evidencias/capturas/            Capturas, nombradas por código
└── informe/                        Informe técnico
```

## Requisitos

- Docker Desktop.
- Un cluster de MongoDB Atlas (sirve el gratuito M0).
- Un usuario de base de datos con rol `readWrite` sobre `contentflow` y `contentflow_analitica`.
- La IP del equipo autorizada en **Network Access** (no abrir a `0.0.0.0/0`).

Los comandos son para PowerShell, ejecutados desde la raíz del repositorio. Reemplaza `<TU-HOST-ATLAS>` y `<usuario>`; la contraseña se pide al ejecutar.

## 1. Cargar los datos

```powershell
docker run --rm -it -v "${PWD}/datos:/datos" mongo:8.0 mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /datos/cargar.js
```

Resultado: usuarios 300, publicaciones 600, reacciones 4840, comentarios 1600 y campanas 12.

## 2. Levantar NiFi

```powershell
Copy-Item .env.example .env
```

Escribe en `.env` una contraseña de 12 caracteres o más y ejecuta:

```powershell
docker compose up -d nifi
```

Entra a `https://localhost:8443/nifi` (el certificado es local, así que el navegador advertirá).

## 3. Limpiar las reacciones (NiFi)

1. Arrastra un **Process Group** al lienzo y sube `nifi/limpieza_reacciones.json`.
2. En los Controller Services del grupo, abre `MongoDBControllerService` y escribe tu **Mongo URI** (sin credenciales), **Database User** y **Password**.
3. Habilita `MongoDBControllerService`, `JsonTreeReader` y `JsonRecordSetWriter`.
4. Con `reacciones_limpias` vacía, inicia `QueryRecord` y `PutMongoRecord`, y luego `GetMongo` **una sola vez**.
5. Verifica 4800 documentos en `contentflow.reacciones_limpias` y detén los procesadores.

Flujo: `GetMongo` (Results Per FlowFile 5000) → `QueryRecord` → `PutMongoRecord`.

```sql
SELECT DISTINCT usuario_id, publicacion_id, tipo_reaccion, fecha FROM FLOWFILE
```

`PutMongoRecord` usa **Bypass Validation = False**: con `True`, un usuario `readWrite` no puede escribir.

## 4. Construir las colecciones analíticas

```powershell
docker run --rm -it -v "${PWD}/scripts:/scripts" mongo:8.0 mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /scripts/actualizar.js
```

| Colección (`contentflow_analitica`) | Documentos |
|---|---|
| `interacciones_publicacion` | 600 |
| `actividad_usuario` | 300 |
| `cumplimiento_campanas` | 12 |

El script es re-ejecutable: reemplaza cada colección sin duplicar datos. Se detiene si `reacciones_limpias` no coincide con las reacciones distintas del origen. Imprime las cantidades de T1 a T6 y los KPIs.

**Nota sobre `$out`:** en el cluster usado, un `$out` directo desde `contentflow` hacia `contentflow_analitica` cortaba la conexión. Cada pipeline termina en `$out` sobre una colección temporal, `$merge` la copia a la base analítica y un último `$out` reemplaza la colección final. Las temporales se eliminan.

## 5. Dashboard en Atlas Charts

Nombre: **ContentFlow – Panel de interacción**. Fuentes: solo las 3 colecciones de `contentflow_analitica`.

| ID | Gráfico | Tipo | Configuración |
|---|---|---|---|
| K1 | Interacciones por publicación (meta ≥ 10) | Number | MEAN de `interacciones` |
| K2 | Usuarios activos % (meta ≥ 90%) | Number | MEAN de `activo_pct` |
| K3 | Campañas cumplidas % (meta ≥ 50%) | Number | MEAN de `cumplida_pct` |
| K4 | Usuarios de alta actividad % (meta ≥ 10%) | Number | MEAN de `alto_pct` |
| V1 | Interacciones promedio por categoría | Column | X `categoria`, Y MEAN `interacciones` |
| V2 | Interacciones promedio por hora | Line | X `hora` sin binning, Y MEAN `interacciones` |
| V3 | Top 10 usuarios más activos | Table | `nombre`, `pais`, `segmento`, `interacciones` |
| V4 | Usuarios por país y segmento | Stacked Column | X `pais`, Y COUNT, series `segmento` |
| V5 | Cumplimiento de campañas % | Column | X `nombre`, Y los dos porcentajes |

Campos calculados:

```
activo_pct    { "$cond": [ { "$gt": ["$interacciones", 0] }, 100, 0 ] }
cumplida_pct  { "$cond": [ { "$eq": ["$estado", "Cumplida"] }, 100, 0 ] }
alto_pct      { "$cond": [ { "$eq": ["$segmento", "Alto"] }, 100, 0 ] }
```

Consulta de V3 (ordena antes de agrupar, porque hay nombres repetidos):

```json
[ { "$sort": { "interacciones": -1 } }, { "$limit": 10 } ]
```

- **Filtro de dashboard:** `categoria`, aplicado solo a `interacciones_publicacion`.
- **Actualización automática:** antigüedad máxima de 4 horas (mínimo del cluster gratuito). Ese plan tampoco permite el refresco manual.

## 6. Evidencia de automatización

1. Capturar el dashboard (antes).
2. Agregar 20 reacciones de prueba (no se duplican si se repite):

```powershell
docker run --rm -it -v "${PWD}/scripts:/scripts" mongo:8.0 mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /scripts/agregar_reacciones.js
```

3. Vaciar la colección limpia:

```powershell
docker run --rm -it mongo:8.0 mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --quiet --eval "db.getSiblingDB('contentflow').reacciones_limpias.deleteMany({})"
```

4. Repetir el paso 3 (NiFi, 4820 documentos) y el paso 4 (`actualizar.js`).
5. Capturar el dashboard (después). Para no esperar la actualización automática, se agregó a la consulta de cada gráfico `{ "_id": { "$ne": null } }`, que no excluye documentos y obliga a leer de nuevo.

| KPI | Meta | Antes | Después |
|---|---|---|---|
| K1 | ≥ 10 | 10.61 | 10.64 |
| K2 | ≥ 90% | 86.33% | 93.00% |
| K3 | ≥ 50% | 16.67% | 33.33% |
| K4 | ≥ 10% | 14.33% | 14.33% |

Las 20 reacciones son datos de prueba dirigidos a usuarios inactivos y a campañas cercanas a su meta.

## Seguridad

No hay contraseñas ni cadenas de conexión con credenciales en el repositorio. `.env` está excluido, `mongosh` pide la contraseña y la exportación de NiFi no incluye propiedades sensibles.
