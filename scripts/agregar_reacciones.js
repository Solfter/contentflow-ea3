// agregar_reacciones.js
// Evidencia de automatización: agrega 20 reacciones de prueba a contentflow.reacciones.
// Son datos dirigidos para que el cambio se note en el dashboard: las emiten 20 usuarios
// inactivos sobre publicaciones de campañas cercanas a su meta de reacciones.
// Si ya se agregaron, no hace nada (no duplica datos).
//
// Uso, desde la raíz del proyecto:
//   docker compose run --rm mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /scripts/agregar_reacciones.js

const origen = db.getSiblingDB("contentflow");

// Reparto de las 20 reacciones: [campaña, cantidad]
const REPARTO = [["camp_12", 1], ["camp_3", 8], ["camp_11", 11]];
const TIPOS = ["Me gusta", "Me encanta", "Me divierte"];
const TOTAL = 20;

// Identificadores fijos, a continuación de los del anexo (react_4841 a react_4860)
const ids = Array.from({ length: TOTAL }, (_, i) => `react_${4841 + i}`);

const antes = origen.reacciones.countDocuments();
const yaAgregadas = origen.reacciones.countDocuments({ _id: { $in: ids } });

if (yaAgregadas > 0) {
  print(`Las reacciones de prueba ya existen (${yaAgregadas}). reacciones: ${antes}. No se agregó nada.`);
} else {
  // Usuario inactivo: sin publicaciones, reacciones ni comentarios con texto
  const autores = origen.publicaciones.distinct("usuario_id");
  const reactores = origen.reacciones.distinct("usuario_id");
  const comentaristas = origen.comentarios.distinct("usuario_id", { comentario: { $regex: "\\S" } });
  const activos = new Set(autores.concat(reactores, comentaristas));
  const inactivos = origen.usuarios
    .find({}, { _id: 1 })
    .sort({ _id: 1 })
    .toArray()
    .map((u) => u._id)
    .filter((id) => !activos.has(id));

  if (inactivos.length < TOTAL) {
    throw new Error(`Se necesitan ${TOTAL} usuarios inactivos y hay ${inactivos.length}.`);
  }

  const nuevas = [];
  for (const [campanaId, cantidad] of REPARTO) {
    const campana = origen.campanas.findOne({ _id: campanaId });
    const asociadas = campana.publicaciones_asociadas;
    for (let i = 0; i < cantidad; i++) {
      const publicacion = origen.publicaciones.findOne({ _id: asociadas[i % asociadas.length] });
      const n = nuevas.length;
      // La reacción ocurre una hora después de publicarse; la fecha se guarda como texto
      const fecha = new Date(Date.parse(`${publicacion.fecha_publicacion}Z`) + 3600000);
      nuevas.push({
        _id: ids[n],
        usuario_id: inactivos[n],
        publicacion_id: publicacion._id,
        tipo_reaccion: TIPOS[n % TIPOS.length],
        fecha: fecha.toISOString().slice(0, 19)
      });
    }
    print(`${campana.nombre}: ${cantidad} reacciones nuevas`);
  }

  origen.reacciones.insertMany(nuevas);

  print(`\nUsuarios inactivos antes de agregar: ${inactivos.length}`);
  print(`contentflow.reacciones: ${antes} -> ${origen.reacciones.countDocuments()}`);
  print("\nSiguiente: vaciar reacciones_limpias, ejecutar el flujo de NiFi y luego actualizar.js");
}
