// actualizar.js
// Construye las colecciones analíticas de ContentFlow en la base "contentflow_analitica".
// Es re-ejecutable: cada pipeline termina en $out, que reemplaza la colección completa.
//
// Requisito: contentflow.reacciones_limpias generada con el flujo de NiFi (T1).
// Uso, desde la raíz del proyecto:
//   docker compose run --rm mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /scripts/actualizar.js

const origen = db.getSiblingDB("contentflow");
const ANALITICA = "contentflow_analitica";
const analitica = db.getSiblingDB(ANALITICA);

// T2: solo cuentan los comentarios con texto (se excluyen los vacíos o con solo espacios)
const SOLO_CON_TEXTO = {
  $match: { $expr: { $ne: [{ $trim: { input: { $ifNull: ["$comentario", ""] } } }, ""] } }
};

// T5: cruce entre colecciones; del documento relacionado basta el _id para contarlo
function cruzar(from, localField, foreignField, as, filtros = []) {
  return {
    $lookup: { from, localField, foreignField, pipeline: [...filtros, { $project: { _id: 1 } }], as }
  };
}

// Primer resultado numérico de una agregación
function valor(coleccion, pipeline) {
  return coleccion.aggregate(pipeline).toArray()[0].valor;
}

// ---------------------------------------------------------------------------
// 0. Control previo: la limpieza de NiFi debe estar al día y sin repeticiones
// ---------------------------------------------------------------------------
print("Paso 0: control de reacciones_limpias");
const distintas = valor(origen.reacciones, [
  { $group: { _id: { u: "$usuario_id", p: "$publicacion_id", t: "$tipo_reaccion", f: "$fecha" } } },
  { $count: "valor" }
]);
const limpias = origen.reacciones_limpias.countDocuments();

if (limpias !== distintas) {
  throw new Error(
    `reacciones_limpias tiene ${limpias} documentos y se esperaban ${distintas}. ` +
    "Vacía esa colección, ejecuta el flujo de NiFi una vez y repite este script."
  );
}

// Índices que usan los $lookup (crearlos de nuevo no tiene efecto)
print("Paso 1: índices");
origen.reacciones_limpias.createIndex({ publicacion_id: 1 });
origen.reacciones_limpias.createIndex({ usuario_id: 1 });
origen.comentarios.createIndex({ publicacion_id: 1 });
origen.comentarios.createIndex({ usuario_id: 1 });
origen.publicaciones.createIndex({ usuario_id: 1 });


// Publicación en la base analítica. En el cluster usado, un $out directo de contentflow
// a contentflow_analitica corta la conexión, por eso cada pipeline termina en $out sobre
// una colección temporal y esta función la traslada: $merge la copia a la base analítica
// y un último $out reemplaza la colección final sin duplicar datos.
function publicar(nombre) {
  const temporal = `tmp_${nombre}`;
  analitica.getCollection(temporal).drop();
  origen.getCollection(temporal).aggregate([
    { $merge: { into: { db: ANALITICA, coll: temporal } } }
  ]);
  analitica.getCollection(temporal).aggregate([{ $out: nombre }]);
  origen.getCollection(temporal).drop();
  analitica.getCollection(temporal).drop();
}

// ---------------------------------------------------------------------------
// 1. interacciones_publicacion: un documento por publicación
// ---------------------------------------------------------------------------
print("Paso 2: interacciones_publicacion");
origen.publicaciones.aggregate([
  cruzar("reacciones_limpias", "_id", "publicacion_id", "r"),
  cruzar("comentarios", "_id", "publicacion_id", "c", [SOLO_CON_TEXTO]),
  // T4: la fecha guardada como texto pasa a tipo fecha
  { $set: { fecha: { $toDate: "$fecha_publicacion" } } },
  { $project: {
      categoria: 1,
      tipo: 1,
      fecha_publicacion: "$fecha",
      hora: { $hour: "$fecha" },
      reacciones: { $size: "$r" },
      comentarios: { $size: "$c" }
  } },
  // T6: métrica de interacción
  { $set: { interacciones: { $add: ["$reacciones", "$comentarios"] } } },
  { $out: "tmp_interacciones_publicacion" }
]);
publicar("interacciones_publicacion");

// ---------------------------------------------------------------------------
// 2. actividad_usuario: un documento por usuario
// ---------------------------------------------------------------------------
print("Paso 3: actividad_usuario");
origen.usuarios.aggregate([
  cruzar("publicaciones", "_id", "usuario_id", "p"),
  cruzar("reacciones_limpias", "_id", "usuario_id", "r"),
  cruzar("comentarios", "_id", "usuario_id", "c", [SOLO_CON_TEXTO]),
  // T3: país sin espacios sobrantes, con mayúscula inicial y el resto en minúscula
  { $set: { paisLimpio: { $trim: { input: "$pais" } } } },
  { $project: {
      nombre: 1,
      pais: { $concat: [
        { $toUpper: { $substrCP: ["$paisLimpio", 0, 1] } },
        { $toLower: { $substrCP: ["$paisLimpio", 1, { $strLenCP: "$paisLimpio" }] } }
      ] },
      dispositivo: 1,
      interacciones: { $add: [{ $size: "$p" }, { $size: "$r" }, { $size: "$c" }] }
  } },
  // T6: segmento según el nivel de actividad
  { $set: { segmento: { $switch: {
      branches: [
        { case: { $gte: ["$interacciones", 40] }, then: "Alto" },
        { case: { $gte: ["$interacciones", 10] }, then: "Medio" },
        { case: { $gte: ["$interacciones", 1] }, then: "Bajo" }
      ],
      default: "Inactivo"
  } } } },
  { $out: "tmp_actividad_usuario" }
]);
publicar("actividad_usuario");

// ---------------------------------------------------------------------------
// 3. cumplimiento_campanas: un documento por campaña
// ---------------------------------------------------------------------------
const porcentaje = (logrado, meta) => ({
  $round: [{ $multiply: [{ $divide: [logrado, meta] }, 100] }, 1]
});
const cumpleReacciones = { $gte: ["$cumplimiento_reacciones", 100] };
const cumpleComentarios = { $gte: ["$cumplimiento_comentarios", 100] };

print("Paso 4: cumplimiento_campanas");
origen.campanas.aggregate([
  // publicaciones_asociadas es un arreglo: $lookup cruza con cualquiera de sus elementos
  cruzar("reacciones_limpias", "publicaciones_asociadas", "publicacion_id", "r"),
  cruzar("comentarios", "publicaciones_asociadas", "publicacion_id", "c", [SOLO_CON_TEXTO]),
  { $project: {
      nombre: 1,
      reacciones_logradas: { $size: "$r" },
      comentarios_logrados: { $size: "$c" },
      meta_reacciones: "$metricas_objetivo.reacciones",
      meta_comentarios: "$metricas_objetivo.comentarios"
  } },
  // T6: porcentaje de cumplimiento y estado
  { $set: {
      cumplimiento_reacciones: porcentaje("$reacciones_logradas", "$meta_reacciones"),
      cumplimiento_comentarios: porcentaje("$comentarios_logrados", "$meta_comentarios")
  } },
  { $set: { estado: { $switch: {
      branches: [
        { case: { $and: [cumpleReacciones, cumpleComentarios] }, then: "Cumplida" },
        { case: { $or: [cumpleReacciones, cumpleComentarios] }, then: "Parcial" }
      ],
      default: "No cumplida"
  } } } },
  { $out: "tmp_cumplimiento_campanas" }
]);
publicar("cumplimiento_campanas");

// ---------------------------------------------------------------------------
// 4. Resumen de la ejecución (evidencia)
// ---------------------------------------------------------------------------
print("Paso 5: resumen");
const publicaciones = analitica.interacciones_publicacion;
const usuarios = analitica.actividad_usuario;
const campanas = analitica.cumplimiento_campanas;

function agrupar(coleccion, campo) {
  return coleccion
    .aggregate([{ $group: { _id: `$${campo}`, n: { $sum: 1 } } }, { $sort: { _id: 1 } }])
    .toArray()
    .map((g) => `${g._id} ${g.n}`)
    .join(", ");
}

const totalReacciones = origen.reacciones.countDocuments();
const totalComentarios = origen.comentarios.countDocuments();
const conTexto = valor(origen.comentarios, [SOLO_CON_TEXTO, { $count: "valor" }]);
const asociadas = valor(origen.campanas, [
  { $unwind: "$publicaciones_asociadas" },
  { $count: "valor" }
]);
const sumar = (campo) => valor(publicaciones, [{ $group: { _id: null, valor: { $sum: campo } } }]);
const variantes = origen.usuarios.distinct("pais").length;
const paises = usuarios.distinct("pais");

print(`\n=== ContentFlow: actualización del ${new Date().toISOString()} ===`);

print("\n--- Colecciones generadas ---");
print(`contentflow.reacciones_limpias: ${limpias}`);
print(`interacciones_publicacion: ${publicaciones.countDocuments()}`);
print(`actividad_usuario: ${usuarios.countDocuments()}`);
print(`cumplimiento_campanas: ${campanas.countDocuments()}`);

print("\n--- Transformaciones (antes -> después) ---");
print(`T1 reacciones: ${totalReacciones} -> ${limpias} (${totalReacciones - limpias} duplicadas eliminadas con NiFi)`);
print(`T2 comentarios: ${totalComentarios} -> ${conTexto} con texto (${totalComentarios - conTexto} vacíos excluidos)`);
print(`T3 país: ${variantes} escrituras distintas -> ${paises.length} países (${paises.join(", ")})`);
print(`T4 fecha_publicacion: ${origen.publicaciones.countDocuments({ fecha_publicacion: { $type: "string" } })} en texto -> ` +
      `${publicaciones.countDocuments({ fecha_publicacion: { $type: "date" } })} en tipo fecha`);
print(`T5 cruces: ${sumar("$reacciones")} reacciones y ${sumar("$comentarios")} comentarios unidos a publicaciones; ` +
      `${asociadas} publicaciones asociadas a campañas`);
print(`T6 interacciones en publicaciones: ${sumar("$interacciones")}`);
print(`T6 segmentos: ${agrupar(usuarios, "segmento")}`);
print(`T6 estados de campaña: ${agrupar(campanas, "estado")}`);

const promedio = (coleccion, expresion) =>
  valor(coleccion, [{ $group: { _id: null, valor: { $avg: expresion } } }]);
const cienSi = (condicion) => ({ $cond: [condicion, 100, 0] });

const kpis = [
  ["K1 Interacciones por publicación", promedio(publicaciones, "$interacciones"), 10, ""],
  ["K2 Usuarios activos", promedio(usuarios, cienSi({ $gt: ["$interacciones", 0] })), 90, "%"],
  ["K3 Campañas cumplidas", promedio(campanas, cienSi({ $eq: ["$estado", "Cumplida"] })), 50, "%"],
  ["K4 Usuarios de alta actividad", promedio(usuarios, cienSi({ $eq: ["$segmento", "Alto"] })), 10, "%"]
];

print("\n--- KPIs ---");
for (const [nombre, resultado, meta, unidad] of kpis) {
  const cumple = resultado >= meta ? "Cumple" : "No cumple";
  print(`${nombre}: ${resultado.toFixed(2)}${unidad} (meta >= ${meta}${unidad}) -> ${cumple}`);
}
