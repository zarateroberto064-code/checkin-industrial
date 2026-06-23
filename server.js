// ═══════════════════════════════════════════════════════════════
// CHECKIN BIOMÉTRICO v2 — server.js
// /home/tyson/checkin2/server.js
// Puerto: 4002 | BD: checkin_db | Usuario: checkin_user
// ═══════════════════════════════════════════════════════════════

const express    = require('express');
const http       = require('http');
const { Server } = require('socket.io');
const path       = require('path');
const { Pool }   = require('pg');
const crypto     = require('crypto');
const cron       = require('node-cron');
require('dotenv').config();

const app    = express();
const server = http.createServer(app);
const io     = new Server(server, { cors: { origin: '*' } });

// ── Pool PostgreSQL ──────────────────────────────────────────
const pool = new Pool({
  user:     process.env.DB_USER || 'checkin_user',
  host:     process.env.DB_HOST || 'localhost',
  database: process.env.DB_NAME || 'checkin_db',
  password: process.env.DB_PASSWORD || '',
  port:     parseInt(process.env.DB_PORT) || 5432,
});

// ── Estado en memoria ────────────────────────────────────────
let estadoTurno = {
  activo:      false,
  turno:       null,
  asistencias: [],
  esperados:   0,
};

let configCache = null;

// Switch manual de tiempo extra — solo aplica entre semana (L-V).
// Sábado/domingo el turno completo ya nace como tiempo extra (ver cron).
let tiempoExtraActivo = false;

// ── Registro activo en memoria ───────────────────────────────
// Evita que dos registros corran en paralelo
let registroEnProceso = null; // { empleado_id, lecturas: [] }

// Anti-rebote por empleado (5 segundos fijos)
const antiRebote = new Map();
const ANTI_REBOTE_MS = 5000;

// ── Helpers ──────────────────────────────────────────────────
function hash(str) {
  return crypto.createHash('sha256').update(str).digest('hex');
}

function horaMX() {
  return new Date().toLocaleTimeString("es-MX", {
    timeZone: "America/Mexico_City", hour12: false,
    hour: "2-digit", minute: "2-digit"
  });
}

function calcularEstado(horaEntrada, turno) {
  if (!turno) return 'indefinido';
  const [hE, mE] = horaEntrada.split(':').map(Number);
  const [hI, mI] = turno.hora_inicio.split(':').map(Number);
  const diffMin  = (hE * 60 + mE) - (hI * 60 + mI);
  if (diffMin < 0)                          return 'anticipado';
  if (diffMin <= turno.tolerancia)          return 'puntual';
  if (diffMin <= turno.limite_retardo)      return 'retardo';
  return 'falta';
}

function minutosAHora(min) {
  const h = Math.floor(Math.abs(min) / 60);
  const m = Math.abs(min) % 60;
  return `${String(h).padStart(2,'0')}:${String(m).padStart(2,'0')}`;
}

async function cargarConfig() {
  try {
    const r = await pool.query('SELECT * FROM config LIMIT 1');
    configCache = r.rows[0] || null;
    if (configCache) tiempoExtraActivo = !!configCache.tiempo_extra_activo;
  } catch(e) { console.error('cargarConfig:', e.message); }
}

async function cargarEstadoTurno() {
  try {
    const t = await pool.query(
      `SELECT t.*, tur.nombre AS turno_nombre, tur.hora_inicio, tur.hora_fin,
              tur.tolerancia, tur.limite_retardo
       FROM turnos_sesion t
       JOIN turnos tur ON tur.id = t.turno_id
       WHERE t.cerrado = false ORDER BY t.id DESC LIMIT 1`
    );
    if (!t.rows.length) { estadoTurno.activo = false; return; }
    const sesion = t.rows[0];
    estadoTurno.activo = true;
    estadoTurno.turno  = sesion;

    const a = await pool.query(
      `SELECT a.*, e.nombre AS emp_nombre, e.emp_id AS emp_codigo, e.puesto
       FROM asistencias a
       JOIN empleados e ON e.id = a.empleado_id
       WHERE a.sesion_id = $1 ORDER BY a.hora_entrada ASC`,
      [sesion.id]
    );
    estadoTurno.asistencias = a.rows;

    const esp = await pool.query(
      'SELECT COUNT(*) FROM empleados WHERE activo = true'
    );
    estadoTurno.esperados = parseInt(esp.rows[0].count);
  } catch(e) { console.error('cargarEstadoTurno:', e.message); }
}

function buildResumen() {
  const a = estadoTurno.asistencias;
  return {
    esperados:   estadoTurno.esperados,
    asistencias: a.filter(x => x.estado !== 'falta').length,
    retardos:    a.filter(x => x.estado === 'retardo').length,
    faltas:      a.filter(x => x.estado === 'falta').length,
    anticipados: a.filter(x => x.estado === 'anticipado').length,
  };
}

function emitirEstado() {
  io.emit('checkin_estado', {
    turnoActivo:  estadoTurno.activo,
    turno:        estadoTurno.turno,
    asistencias:  estadoTurno.asistencias,
    resumen:      buildResumen(),
  });
}

// Obtiene el socket del driver (rol identificado)
function getDriverSocket() {
  return [...io.sockets.sockets.values()].find(s => s.rol === 'driver') || null;
}

// ── Middleware ───────────────────────────────────────────────
app.use(express.json());
app.use(express.static('/home/checkin.ciberventaia.com/public_html'));

function soloLectura(req, res, next) {
  const origen = req.headers['x-origen'] || '';
  if (origen === 'jefes') {
    return res.status(403).json({ error: 'Vista jefes — solo lectura' });
  }
  next();
}

// ── REST: Configuración ──────────────────────────────────────
app.get('/api/config', async (req, res) => {
  try {
    const r = await pool.query('SELECT * FROM config LIMIT 1');
    res.json(r.rows[0] || {});
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/config', soloLectura, async (req, res) => {
  try {
    const { razon_social, rfc, password } = req.body;
    const passHash = password ? hash(password) : null;
    const existe = await pool.query('SELECT id FROM config LIMIT 1');
    if (existe.rows.length) {
      const sets = [];
      const vals = [];
      let i = 1;
      if (razon_social) { sets.push(`razon_social=$${i++}`); vals.push(razon_social); }
      if (rfc)          { sets.push(`rfc=$${i++}`);          vals.push(rfc); }
      if (passHash)     { sets.push(`pass_hash=$${i++}`);    vals.push(passHash); }
      if (sets.length)  await pool.query(`UPDATE config SET ${sets.join(',')} WHERE id=${existe.rows[0].id}`, vals);
    } else {
      await pool.query(
        'INSERT INTO config (razon_social, rfc, pass_hash) VALUES ($1,$2,$3)',
        [razon_social, rfc, passHash || hash('admin1234')]
      );
    }
    await cargarConfig();
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/config/verificar', async (req, res) => {
  try {
    const { password } = req.body;
    const r = await pool.query('SELECT pass_hash FROM config LIMIT 1');
    if (!r.rows.length) return res.json({ ok: false });
    res.json({ ok: r.rows[0].pass_hash === hash(password) });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/config/purga', soloLectura, async (req, res) => {
  try {
    const { confirmacion } = req.body;
    if (confirmacion !== 'BORRAR TODO')
      return res.status(403).json({ error: 'Confirmacion invalida' });

    await pool.query('TRUNCATE empleados, turnos, huellas, asistencias, turnos_sesion RESTART IDENTITY CASCADE');
    estadoTurno = { activo: false, turno: null, asistencias: [], esperados: 0 };
    registroEnProceso = null;
    antiRebote.clear();
    io.emit("limpiar_cache");
    emitirEstado();
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ── REST: Turnos ─────────────────────────────────────────────
app.get('/api/turnos', async (req, res) => {
  try {
    const r = await pool.query('SELECT * FROM turnos ORDER BY id ASC');
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/turnos', soloLectura, async (req, res) => {
  try {
    const { nombre, hora_inicio, hora_fin, tolerancia, limite_retardo } = req.body;
    const r = await pool.query(
      'INSERT INTO turnos (nombre, hora_inicio, hora_fin, tolerancia, limite_retardo) VALUES ($1,$2,$3,$4,$5) RETURNING *',
      [nombre, hora_inicio, hora_fin, tolerancia || 10, limite_retardo || 30]
    );
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.put('/api/turnos/:id', soloLectura, async (req, res) => {
  try {
    const { nombre, hora_inicio, hora_fin, tolerancia, limite_retardo } = req.body;
    const r = await pool.query(
      'UPDATE turnos SET nombre=$1, hora_inicio=$2, hora_fin=$3, tolerancia=$4, limite_retardo=$5 WHERE id=$6 RETURNING *',
      [nombre, hora_inicio, hora_fin, tolerancia, limite_retardo, req.params.id]
    );
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.delete('/api/turnos/:id', soloLectura, async (req, res) => {
  try {
    await pool.query('DELETE FROM turnos WHERE id=$1', [req.params.id]);
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ── REST: Empleados ──────────────────────────────────────────
app.get('/api/empleados', async (req, res) => {
  try {
    const { todos } = req.query;
    // BUG-02: incluir tiene_huella via EXISTS subquery a tabla huellas
    let query = `
      SELECT e.*,
             EXISTS(SELECT 1 FROM huellas h WHERE h.empleado_id = e.id) AS tiene_huella
      FROM empleados e
    `;
    if (!todos) query += ' WHERE e.activo = true';
    query += ' ORDER BY e.seq ASC';
    const r = await pool.query(query);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/empleados', soloLectura, async (req, res) => {
  try {
    const { nombre, rfc, puesto } = req.body;
    const last = await pool.query('SELECT MAX(seq) AS mx FROM empleados');
    const seq  = (last.rows[0].mx || 0) + 1;
    const empId = `EMP-${String(seq).padStart(3,'0')}`;
    const r = await pool.query(
      'INSERT INTO empleados (seq, emp_id, nombre, rfc, puesto) VALUES ($1,$2,$3,$4,$5) RETURNING *',
      [seq, empId, nombre, rfc || null, puesto || null]
    );
    const esp = await pool.query('SELECT COUNT(*) FROM empleados WHERE activo = true');
    estadoTurno.esperados = parseInt(esp.rows[0].count);
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.put('/api/empleados/:id', soloLectura, async (req, res) => {
  try {
    const { nombre, rfc, puesto } = req.body;
    const r = await pool.query(
      'UPDATE empleados SET nombre=$1, rfc=$2, puesto=$3 WHERE id=$4 RETURNING *',
      [nombre, rfc || null, puesto || null, req.params.id]
    );
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.delete('/api/empleados/:id', soloLectura, async (req, res) => {
  try {
    await pool.query(
      'UPDATE empleados SET activo=false, fecha_baja=NOW() WHERE id=$1',
      [req.params.id]
    );
    const esp = await pool.query('SELECT COUNT(*) FROM empleados WHERE activo = true');
    estadoTurno.esperados = parseInt(esp.rows[0].count);
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/empleados/csv', soloLectura, async (req, res) => {
  try {
    const { empleados } = req.body;
    const last  = await pool.query('SELECT MAX(seq) AS mx FROM empleados');
    let   seq   = (last.rows[0].mx || 0);
    const inserts = [];
    for (const e of empleados) {
      seq++;
      const empId = `EMP-${String(seq).padStart(3,'0')}`;
      inserts.push(pool.query(
        'INSERT INTO empleados (seq, emp_id, nombre, rfc, puesto) VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING',
        [seq, empId, e.nombre, e.rfc || null, e.puesto || null]
      ));
    }
    await Promise.all(inserts);
    const esp = await pool.query('SELECT COUNT(*) FROM empleados WHERE activo = true');
    estadoTurno.esperados = parseInt(esp.rows[0].count);
    res.json({ ok: true, insertados: empleados.length });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ── REST: Asistencias / Turno ────────────────────────────────
app.post('/api/turno/abrir', soloLectura, async (req, res) => {
  try {
    if (estadoTurno.activo)
      return res.status(400).json({ error: 'Ya hay un turno activo' });
    const { turno_id } = req.body;
    const t = await pool.query('SELECT * FROM turnos WHERE id=$1', [turno_id]);
    if (!t.rows.length) return res.status(404).json({ error: 'Turno no encontrado' });
    const s = await pool.query(
      'INSERT INTO turnos_sesion (turno_id) VALUES ($1) RETURNING *',
      [turno_id]
    );
    const sesion = { ...t.rows[0], ...s.rows[0], turno_nombre: t.rows[0].nombre };
    estadoTurno.activo      = true;
    estadoTurno.turno       = sesion;
    estadoTurno.asistencias = [];
    const esp = await pool.query('SELECT COUNT(*) FROM empleados WHERE activo = true');
    estadoTurno.esperados = parseInt(esp.rows[0].count);
    emitirEstado();
    res.json({ ok: true, sesion });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/turno/cerrar', soloLectura, async (req, res) => {
  try {
    if (!estadoTurno.activo)
      return res.status(400).json({ error: 'No hay turno activo' });
    await pool.query(
      'UPDATE turnos_sesion SET cerrado=true, fecha_cierre=NOW() WHERE id=$1',
      [estadoTurno.turno.id]
    );
    estadoTurno.activo      = false;
    estadoTurno.turno       = null;
    estadoTurno.asistencias = [];
    emitirEstado();
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ── Switch manual de tiempo extra (Jefes) ────────────────────
// Solo tiene efecto entre semana — si el turno activo ya es de
// fin de semana, todo se marca tiempo extra automáticamente y
// este switch no aplica (se ignora visualmente en el frontend).
app.get('/api/tiempo-extra', (req, res) => {
  res.json({ activo: tiempoExtraActivo });
});

app.post('/api/tiempo-extra/toggle', async (req, res) => {
  try {
    if (!estadoTurno.activo) {
      return res.status(400).json({ error: 'No hay turno activo' });
    }
    tiempoExtraActivo = !tiempoExtraActivo;
    await pool.query('UPDATE config SET tiempo_extra_activo=$1', [tiempoExtraActivo]);
    io.emit('tiempo_extra_estado', { activo: tiempoExtraActivo });
    console.log(`[TIEMPO EXTRA] Switch manual: ${tiempoExtraActivo ? 'ACTIVADO' : 'DESACTIVADO'}`);
    res.json({ ok: true, activo: tiempoExtraActivo });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/checkin/manual', soloLectura, async (req, res) => {
  try {
    if (!estadoTurno.activo)
      return res.status(400).json({ error: 'No hay turno activo' });
    const { empleado_id } = req.body;
    const yaExiste = estadoTurno.asistencias.find(a => a.empleado_id === empleado_id);
    if (yaExiste) return res.status(400).json({ error: 'Ya registrado en este turno' });

    const horaEntrada = horaMX();
    const estado      = calcularEstado(horaEntrada, estadoTurno.turno);
    const emp = await pool.query('SELECT * FROM empleados WHERE id=$1', [empleado_id]);
    if (!emp.rows.length) return res.status(404).json({ error: 'Empleado no encontrado' });

    const esTiempoExtra = !!estadoTurno.turno.es_fin_de_semana || tiempoExtraActivo;
    const r = await pool.query(
      'INSERT INTO asistencias (sesion_id, empleado_id, hora_entrada, estado, metodo, tiempo_extra) VALUES ($1,$2,$3,$4,$5,$6) RETURNING *',
      [estadoTurno.turno.id, empleado_id, horaEntrada, estado, 'manual', esTiempoExtra]
    );
    const registro = {
      ...r.rows[0],
      emp_nombre:  emp.rows[0].nombre,
      emp_codigo:  emp.rows[0].emp_id,
      puesto:      emp.rows[0].puesto,
    };
    estadoTurno.asistencias.push(registro);

    // BUG-08: emitir alerta visual también para check-in manual
    const colorSemaforo = estado === 'puntual'    ? 'verde'
                        : estado === 'anticipado' ? 'verde'
                        : estado === 'retardo'    ? 'naranja' : 'rojo';
    io.emit('checkin_alerta', {
      tipo:       colorSemaforo,
      nombre:     emp.rows[0].nombre,
      emp_codigo: emp.rows[0].emp_id,
      estado,
      horaEntrada,
    });

    emitirEstado();
    res.json({ ok: true, registro });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/checkout/:asistencia_id', soloLectura, async (req, res) => {
  try {
    const horaSalida = horaMX();
    await pool.query(
      'UPDATE asistencias SET hora_salida=$1 WHERE id=$2',
      [horaSalida, req.params.asistencia_id]
    );
    const idx = estadoTurno.asistencias.findIndex(a => a.id === parseInt(req.params.asistencia_id));
    if (idx !== -1) estadoTurno.asistencias[idx].hora_salida = horaSalida;
    emitirEstado();
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ── REST: Huellas ────────────────────────────────────────────
app.post('/api/huellas/registrar', soloLectura, async (req, res) => {
  try {
    const { empleado_id, plantilla, dedo } = req.body;
    await pool.query(
      `INSERT INTO huellas (empleado_id, plantilla, dedo)
       VALUES ($1,$2,$3)
       ON CONFLICT (empleado_id, dedo) DO UPDATE SET plantilla=$2, actualizado=NOW()`,
      [empleado_id, plantilla, dedo || 0]
    );
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/huellas/match', async (req, res) => {
  try {
    const { plantilla } = req.body;
    const r = await pool.query(
      `SELECT h.*, e.nombre, e.emp_id AS emp_codigo, e.puesto, e.id AS emp_db_id
       FROM huellas h JOIN empleados e ON e.id = h.empleado_id
       WHERE e.activo = true`
    );
    if (!r.rows.length) return res.json({ match: false });
    const match = r.rows.find(h => h.plantilla === plantilla);
    if (!match) return res.json({ match: false });
    res.json({
      match:       true,
      empleado_id: match.emp_db_id,
      nombre:      match.nombre,
      emp_codigo:  match.emp_codigo,
      puesto:      match.puesto,
    });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ── REST: lista completa de plantillas para precarga del driver ──
// El driver llama a este endpoint al arrancar para cargar la caché del SDK
// (ZKFPM_DBAdd) y poder hacer matching biométrico local con ZKFPM_DBIdentify.
// Devuelve solo empleados activos con huella registrada.
app.get('/api/huellas/todas', async (req, res) => {
  try {
    const r = await pool.query(
      `SELECT h.empleado_id, h.plantilla
       FROM huellas h
       JOIN empleados e ON e.id = h.empleado_id
       WHERE e.activo = true`
    );
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ── REST: Reportes ───────────────────────────────────────────
app.get('/api/reportes', async (req, res) => {
  try {
    const { fecha_inicio, fecha_fin, empleado_id, estado } = req.query;
    let where = ['1=1'];
    const vals = [];
    let i = 1;

    if (fecha_inicio) { where.push(`ts.fecha_apertura::date >= $${i++}`); vals.push(fecha_inicio); }
    if (fecha_fin)    { where.push(`ts.fecha_apertura::date <= $${i++}`); vals.push(fecha_fin); }
    if (empleado_id)  { where.push(`a.empleado_id = $${i++}`);            vals.push(empleado_id); }
    if (estado)       { where.push(`a.estado = $${i++}`);                 vals.push(estado); }

    const query = `
      SELECT
        a.id, a.hora_entrada, a.hora_salida, a.estado, a.metodo,
        e.emp_id AS emp_codigo, e.nombre AS emp_nombre, e.puesto,
        t.nombre AS turno_nombre,
        TO_CHAR(ts.fecha_apertura::date, 'DD/MM/YYYY') AS fecha,
        CASE
          WHEN a.hora_salida IS NOT NULL THEN
            EXTRACT(EPOCH FROM (a.hora_salida::time - a.hora_entrada::time))/3600
          ELSE NULL
        END AS horas_laboradas
      FROM asistencias a
      JOIN empleados e      ON e.id  = a.empleado_id
      JOIN turnos_sesion ts ON ts.id = a.sesion_id
      JOIN turnos t         ON t.id  = ts.turno_id
      WHERE ${where.join(' AND ')}
      ORDER BY ts.fecha_apertura DESC, a.hora_entrada ASC
    `;
    const r = await pool.query(query, vals);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ── Reporte de nómina — CSV descargable (abre directo en Excel) ──
app.get('/api/reportes/csv', async (req, res) => {
  try {
    const { fecha_inicio, fecha_fin, empleado_id, estado } = req.query;
    let where = ['1=1'];
    const vals = [];
    let i = 1;

    if (fecha_inicio) { where.push(`ts.fecha_apertura::date >= $${i++}`); vals.push(fecha_inicio); }
    if (fecha_fin)    { where.push(`ts.fecha_apertura::date <= $${i++}`); vals.push(fecha_fin); }
    if (empleado_id)  { where.push(`a.empleado_id = $${i++}`);            vals.push(empleado_id); }
    if (estado)       { where.push(`a.estado = $${i++}`);                 vals.push(estado); }

    const query = `
      SELECT
        e.emp_id AS emp_codigo, e.nombre AS emp_nombre, e.puesto,
        TO_CHAR(ts.fecha_apertura::date, 'DD/MM/YYYY') AS fecha,
        a.hora_entrada, a.hora_salida, a.estado, a.metodo,
        CASE WHEN a.tiempo_extra THEN 'Tiempo Extra' ELSE 'Normal' END AS tipo,
        CASE
          WHEN a.hora_salida IS NOT NULL THEN
            ROUND((EXTRACT(EPOCH FROM (a.hora_salida::time - a.hora_entrada::time))/3600)::numeric, 2)
          ELSE NULL
        END AS horas_laboradas
      FROM asistencias a
      JOIN empleados e      ON e.id  = a.empleado_id
      JOIN turnos_sesion ts ON ts.id = a.sesion_id
      JOIN turnos t         ON t.id  = ts.turno_id
      WHERE ${where.join(' AND ')}
      ORDER BY ts.fecha_apertura ASC, a.hora_entrada ASC
    `;
    const r = await pool.query(query, vals);

    const encabezados = ['Codigo','Nombre','Puesto','Fecha','Entrada','Salida','Estado','Metodo','Tipo','HorasLaboradas'];
    const filas = r.rows.map(row => [
      row.emp_codigo, row.emp_nombre, row.puesto || '', row.fecha,
      row.hora_entrada || '', row.hora_salida || '', row.estado,
      row.metodo, row.tipo, row.horas_laboradas ?? ''
    ]);

    const escaparCSV = (valor) => {
      const str = String(valor);
      if (str.includes(',') || str.includes('"') || str.includes('\n')) {
        return '"' + str.replace(/"/g, '""') + '"';
      }
      return str;
    };

    const lineas = [encabezados.join(',')];
    for (const fila of filas) {
      lineas.push(fila.map(escaparCSV).join(','));
    }
    const csv = '\uFEFF' + lineas.join('\r\n');

    res.setHeader('Content-Type', 'text/csv; charset=utf-8');
    res.setHeader('Content-Disposition', `attachment; filename="nomina_${fecha_inicio || 'todo'}_${fecha_fin || 'hoy'}.csv"`);
    res.send(csv);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/api/reportes/empleados', async (req, res) => {
  try {
    const r = await pool.query(`
      SELECT id, emp_id, nombre, puesto, activo, fecha_baja
      FROM empleados
      WHERE activo = true
         OR (activo = false AND fecha_baja > NOW() - INTERVAL '2 years')
      ORDER BY seq ASC
    `);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ── Socket.io ────────────────────────────────────────────────
io.on('connection', (socket) => {
  console.log(`[WS] Conectado: ${socket.id}`);

  // Estado inmediato al conectar
  socket.emit('checkin_estado', {
    turnoActivo:  estadoTurno.activo,
    turno:        estadoTurno.turno,
    asistencias:  estadoTurno.asistencias,
    resumen:      buildResumen(),
  });

  // ── Identificación de rol ────────────────────────────────
  // El driver debe emitir esto al conectar: { rol: 'driver' }
  // El admin/jefes: { rol: 'admin' } | { rol: 'jefes' }
  socket.on('identificar_rol', (data) => {
    const rolesValidos = ['driver', 'admin', 'jefes'];
    if (!rolesValidos.includes(data?.rol)) return;

    // BUG-07: si se identifica un nuevo driver, matar cualquier driver zombie previo
    // para que getDriverSocket() siempre apunte al socket vivo correcto.
    if (data.rol === 'driver') {
      for (const s of io.sockets.sockets.values()) {
        if (s.rol === 'driver' && s.id !== socket.id) {
          console.warn(`[WS] Driver zombie ${s.id} desconectado por nuevo driver ${socket.id}`);
          s.disconnect(true);
        }
      }
    }

    socket.rol = data.rol;
    console.log(`[WS] ${socket.id} → rol: ${socket.rol}`);
  });

  // ── Huella detectada (check-in biométrico) ───────────────
  // ── Check-in biométrico (arquitectura nueva) ─────────────
  //
  // El driver hace el matching localmente con ZKFPM_DBIdentify del SDK ZKTeco
  // (necesario porque las plantillas biométricas requieren un algoritmo de
  // matching con tolerancia, no comparación por string equality).
  //
  // Eventos esperados desde el driver:
  //   - 'empleado_identificado' { empleado_id, score }: match exitoso
  //   - 'huella_no_reconocida' {}: lectura tomada pero sin match en caché
  //
  // El servidor solo recibe IDs ya resueltos y registra la asistencia.

  async function procesarCheckin(empleado_id, sockOrigen) {
    if (!estadoTurno.activo) {
      sockOrigen.emit('checkin_resultado', {
        ok: false, estado: 'sin_turno', mensaje: 'No hay turno activo'
      });
      return;
    }

    const r = await pool.query(
      `SELECT id, nombre, emp_id AS emp_codigo, puesto
       FROM empleados WHERE id = $1 AND activo = true LIMIT 1`,
      [empleado_id]
    );
    if (!r.rows.length) {
      sockOrigen.emit('checkin_resultado', {
        ok: false, estado: 'no_reconocido', mensaje: 'Empleado no encontrado'
      });
      io.emit('checkin_alerta', { tipo: 'rojo', mensaje: 'Empleado no encontrado' });
      return;
    }

    const emp = r.rows[0];

    // ANTI-REBOTE TECNICO (5s fijos por empleado)
    const ahoraMs = Date.now();
    const ultimaRebote = antiRebote.get(emp.id);
    if (ultimaRebote && (ahoraMs - ultimaRebote) < ANTI_REBOTE_MS) {
      console.log(`[CHECKIN] Anti-rebote: ${emp.nombre} ignorado (${ahoraMs - ultimaRebote}ms)`);
      return;
    }

    // BLOQUEO OPERATIVO CONFIGURABLE
    const cfgBloqueo = await pool.query('SELECT bloqueo_minutos FROM config LIMIT 1');
    const bloqueoMin = cfgBloqueo.rows[0]?.bloqueo_minutos ?? 3;
    const BLOQUEO_MS = bloqueoMin * 60 * 1000;

    const asistenciaHoy = estadoTurno.asistencias.find(a => a.empleado_id === emp.id);

    if (asistenciaHoy) {
      // Usar timestamp real del Map antiRebote para evitar bugs de zona horaria
      // El Map guarda Date.now() en UTC puro, sin conversion de strings
      const tsUltimaMarca = antiRebote.get(emp.id);
      if (tsUltimaMarca) {
        const diffMs  = ahoraMs - tsUltimaMarca;
        const diffMin = Math.floor(diffMs / 60000);
        if (diffMs < BLOQUEO_MS) {
          const esperaMin = bloqueoMin - diffMin;
          const msg = `Ya marcaste hace ${diffMin} min. Espera ${esperaMin} min para volver a marcar.`;
          console.log(`[CHECKIN] Bloqueo operativo: ${emp.nombre} - ${msg}`);
          sockOrigen.emit('checkin_resultado', {
            ok: false, estado: 'bloqueado',
            nombre: emp.nombre, emp_codigo: emp.emp_codigo,
            mensaje: msg, espera_min: esperaMin
          });
          io.emit('checkin_alerta', {
            tipo: 'rojo', estado: 'bloqueado',
            nombre: emp.nombre, emp_codigo: emp.emp_codigo,
            mensaje: msg
          });
          return;
        }
      }
    }

    // Registrar anti-rebote ANTES de procesar
    antiRebote.set(emp.id, ahoraMs);

    // ESTADO A: Sin asistencia hoy -> ENTRADA
    if (!asistenciaHoy) {
      const horaEntrada = horaMX();
      const estado      = calcularEstado(horaEntrada, estadoTurno.turno);
      const esTiempoExtra = !!estadoTurno.turno.es_fin_de_semana || tiempoExtraActivo;
      const ins = await pool.query(
        'INSERT INTO asistencias (sesion_id, empleado_id, hora_entrada, estado, metodo, tiempo_extra) VALUES ($1,$2,$3,$4,$5,$6) RETURNING *',
        [estadoTurno.turno.id, emp.id, horaEntrada, estado, 'biometrico', esTiempoExtra]
      );
      const registro = {
        ...ins.rows[0],
        emp_nombre: emp.nombre,
        emp_codigo: emp.emp_codigo,
        puesto:     emp.puesto,
      };
      estadoTurno.asistencias.push(registro);
      const colorSemaforo = (estado === 'puntual' || estado === 'anticipado') ? 'verde'
                          : estado === 'retardo' ? 'naranja' : 'rojo';
      sockOrigen.emit('checkin_resultado', {
        ok: true, estado: 'entrada', colorSemaforo,
        nombre: emp.nombre, emp_codigo: emp.emp_codigo,
        puesto: emp.puesto, horaEntrada, estadoAsistencia: estado
      });
      io.emit('checkin_alerta', {
        tipo: colorSemaforo, estado: 'entrada',
        nombre: emp.nombre, emp_codigo: emp.emp_codigo,
        horaEntrada
      });
      emitirEstado();
      return;
    }

    // ESTADO B: Tiene entrada pero NO salida -> SALIDA
    if (asistenciaHoy && !asistenciaHoy.hora_salida) {
      const horaSalida = horaMX();
      await pool.query(
        'UPDATE asistencias SET hora_salida=$1 WHERE id=$2',
        [horaSalida, asistenciaHoy.id]
      );
      const idx = estadoTurno.asistencias.findIndex(a => a.id === asistenciaHoy.id);
      if (idx !== -1) estadoTurno.asistencias[idx].hora_salida = horaSalida;
      sockOrigen.emit('checkin_resultado', {
        ok: true, estado: 'salida',
        nombre: emp.nombre, emp_codigo: emp.emp_codigo,
        horaSalida
      });
      io.emit('checkin_alerta', {
        tipo: 'azul', estado: 'salida',
        nombre: emp.nombre, emp_codigo: emp.emp_codigo,
        horaSalida
      });
      emitirEstado();
      return;
    }

    // ESTADO C: Ya tiene entrada Y salida -> Jornada completa
    sockOrigen.emit('checkin_resultado', {
      ok: false, estado: 'jornada_completa',
      nombre: emp.nombre, emp_codigo: emp.emp_codigo,
      mensaje: `${emp.nombre} ya completo su jornada hoy.`
    });
    io.emit('checkin_alerta', {
      tipo: 'gris', estado: 'jornada_completa',
      nombre: emp.nombre, emp_codigo: emp.emp_codigo,
      mensaje: 'Jornada completa'
    });

    emitirEstado();
  }

  // Handler nuevo: driver ya identificó al empleado localmente
  socket.on('empleado_identificado', async (data) => {
    try {
      const { empleado_id, score } = data || {};
      if (!empleado_id) return;
      console.log(`[CHECKIN] Match local: empleado ${empleado_id} (score ${score || '?'})`);
      await procesarCheckin(empleado_id, socket);
    } catch(e) {
      console.error('[CHECKIN]', e.message);
      socket.emit('checkin_resultado', { ok: false, estado: 'error', mensaje: e.message });
    }
  });

  // Handler nuevo: driver capturó huella pero no encontró match en caché
  socket.on('huella_no_reconocida', () => {
    socket.emit('checkin_resultado', {
      ok: false, estado: 'no_reconocido', mensaje: 'Huella no reconocida'
    });
    io.emit('checkin_alerta', { tipo: 'rojo', mensaje: 'Huella no reconocida' });
  });

  // Handler legacy mantenido por compatibilidad — el driver nuevo NO lo usa.
  // Si llega aquí significa que está conectado un driver viejo. Lo dejamos
  // funcionando con la lógica vieja (rota para hardware real) por si acaso.
  socket.on('huella_detectada', async (data) => {
    try {
      if (!estadoTurno.activo) {
        socket.emit('checkin_resultado', {
          ok: false, estado: 'sin_turno', mensaje: 'No hay turno activo'
        });
        return;
      }
      const r = await pool.query(
        `SELECT h.*, e.nombre, e.emp_id AS emp_codigo, e.puesto, e.id AS emp_db_id
         FROM huellas h JOIN empleados e ON e.id = h.empleado_id
         WHERE e.activo = true AND h.plantilla = $1 LIMIT 1`,
        [data.plantilla]
      );
      if (!r.rows.length) {
        socket.emit('checkin_resultado', {
          ok: false, estado: 'no_reconocido', mensaje: 'Huella no reconocida'
        });
        io.emit('checkin_alerta', { tipo: 'rojo', mensaje: 'Huella no reconocida (driver legacy)' });
        return;
      }
      await procesarCheckin(r.rows[0].emp_db_id, socket);
    } catch(e) {
      console.error('[CHECKIN legacy]', e.message);
      socket.emit('checkin_resultado', { ok: false, estado: 'error', mensaje: e.message });
    }
  });

  // ── Registro biométrico — flujo 3 lecturas ───────────────
  //
  // Flujo completo:
  //   admin     → servidor: iniciar_registro_huella { empleado_id }
  //   servidor  → driver:   capturar_lectura        { empleado_id, lectura: 1 }
  //   driver    → servidor: lectura_huella           { empleado_id, lectura: 1, plantilla }
  //   servidor  → todos:    registro_huella_progreso { lectura: 2 }  (indica "esperando 2")
  //   servidor  → driver:   capturar_lectura        { empleado_id, lectura: 2 }
  //   driver    → servidor: lectura_huella           { empleado_id, lectura: 2, plantilla }
  //   servidor  → todos:    registro_huella_progreso { lectura: 3 }
  //   servidor  → driver:   capturar_lectura        { empleado_id, lectura: 3 }
  //   driver    → servidor: lectura_huella           { empleado_id, lectura: 3, plantilla }
  //   servidor  → BD:       INSERT huellas
  //   servidor  → todos:    registro_huella_progreso { lectura: 4 }  (completado)

  socket.on('iniciar_registro_huella', (data) => {
    const { empleado_id } = data || {};
    if (!empleado_id) return;

    // Cancelar cualquier registro previo colgado
    registroEnProceso = { empleado_id, lecturas: [] };
    console.log(`[HUELLA] Inicio registro — empleado ${empleado_id}`);

    // Informar al frontend: esperando lectura 1
    io.emit('registro_huella_progreso', {
      empleado_id,
      lectura: 1,
      total:   3,
    });

    // Ordenar al driver que capture la lectura 1
    const driver = getDriverSocket();
    if (driver) {
      driver.emit('capturar_lectura', { empleado_id, lectura: 1 });
      console.log(`[HUELLA] → driver ${driver.id}: capturar_lectura 1`);
    } else {
      console.warn('[HUELLA] Driver no conectado');
      io.emit('registro_huella_error', {
        empleado_id,
        mensaje: 'Driver no conectado — conecta el lector y reintenta',
      });
    }
  });

  socket.on('lectura_huella', async (data) => {
    const { empleado_id, lectura, plantilla } = data || {};

    // Validar que corresponde al registro activo
    if (!registroEnProceso || registroEnProceso.empleado_id !== empleado_id) {
      console.warn(`[HUELLA] Lectura huérfana ignorada — empleado ${empleado_id}`);
      return;
    }
    if (!plantilla) {
      console.error(`[HUELLA] Lectura ${lectura} sin plantilla`);
      return;
    }

    registroEnProceso.lecturas.push({ lectura, plantilla });
    console.log(`[HUELLA] Lectura ${lectura} recibida — empleado ${empleado_id}`);

    if (lectura < 3) {
      // Notificar frontend: avanzar al siguiente paso
      io.emit('registro_huella_progreso', {
        empleado_id,
        lectura:  lectura + 1,
        total:    3,
      });

      // Re-disparar al driver para la siguiente lectura
      const driver = getDriverSocket();
      if (driver) {
        driver.emit('capturar_lectura', { empleado_id, lectura: lectura + 1 });
        console.log(`[HUELLA] → driver: capturar_lectura ${lectura + 1}`);
      } else {
        console.warn('[HUELLA] Driver desconectado entre lecturas');
        io.emit('registro_huella_error', {
          empleado_id,
          mensaje: 'Driver desconectado — proceso cancelado',
        });
        registroEnProceso = null;
      }
    } else {
      // Lectura 3 — guardar plantilla en BD y cerrar proceso
      try {
        await pool.query(
          `INSERT INTO huellas (empleado_id, plantilla, dedo)
           VALUES ($1, $2, $3)
           ON CONFLICT (empleado_id, dedo) DO UPDATE SET plantilla=$2, actualizado=NOW()`,
          [empleado_id, plantilla, 0]
        );
        registroEnProceso = null;
        console.log(`[HUELLA] Empleado ${empleado_id} registrado correctamente`);

        // lectura 4 = señal de completado para el frontend
        io.emit('registro_huella_progreso', {
          empleado_id,
          lectura: 4,
          total:   3,
        });

        // Notificar a TODOS los drivers conectados que refresquen su caché
        // del SDK (ZKFPM_DBAdd) para que la nueva huella sea identificable
        // en check-ins subsecuentes sin reiniciar el driver.
        // origenSocketId permite al driver que originó el registro saltarse
        // el refresh (ya hizo DBAdd local) y evitar inestabilidad del SDK.
        io.emit('huellas_actualizadas', {
          empleado_id,
          origenSocketId: socket.id,
        });
      } catch(e) {
        console.error('[HUELLA] Error guardando en BD:', e.message);
        io.emit('registro_huella_error', {
          empleado_id,
          mensaje: 'Error al guardar huella — intenta de nuevo',
        });
        registroEnProceso = null;
      }
    }
  });

  // Handler: el driver no pudo fusionar las 3 lecturas con GenRegTemplate
  // (huellas demasiado distintas entre sí — sensor mal posicionado, dedo
  // diferente en cada lectura, etc). Cerramos el flujo en BD y notificamos
  // al frontend para que cierre el modal.
  socket.on('lectura_huella_fallo', (data) => {
    const { empleado_id } = data || {};
    console.warn(`[HUELLA] Driver reportó fallo de fusión — empleado ${empleado_id}`);
    if (registroEnProceso && registroEnProceso.empleado_id === empleado_id) {
      registroEnProceso = null;
    }
    io.emit('registro_huella_error', {
      empleado_id,
      mensaje: 'Las 3 lecturas no coinciden. Usa el mismo dedo y presiona firme las 3 veces.',
    });
  });

  // ── Checkout por socket ──────────────────────────────────
  socket.on('checkout', async (data) => {
    try {
      const horaSalida = horaMX();
      await pool.query(
        'UPDATE asistencias SET hora_salida=$1 WHERE id=$2',
        [horaSalida, data.asistencia_id]
      );
      const idx = estadoTurno.asistencias.findIndex(a => a.id === data.asistencia_id);
      if (idx !== -1) estadoTurno.asistencias[idx].hora_salida = horaSalida;
      emitirEstado();
    } catch(e) { console.error('[CHECKOUT]', e.message); }
  });

  socket.on('disconnect', () => {
    if (socket.rol === 'driver') {
      console.warn('[WS] Driver desconectado — registro cancelado si estaba activo');
      if (registroEnProceso) {
        io.emit('registro_huella_error', {
          empleado_id: registroEnProceso.empleado_id,
          mensaje: 'Driver desconectado — proceso cancelado',
        });
        registroEnProceso = null;
      }
    }
    console.log(`[WS] Desconectado: ${socket.id}`);
  });
});

// ── Cron: apertura/cierre automático de turno ────────────────
const TURNO_ID_FIJO = 14; // "Turno General" 06:45-15:30

async function abrirTurnoAutomatico() {
  try {
    if (estadoTurno.activo) {
      console.log('[CRON] Turno ya activo, no se abre otro');
      return;
    }
    const diaSemana = new Date().toLocaleDateString('es-MX', {
      timeZone: 'America/Mexico_City', weekday: 'long'
    });
    const esFinDeSemana = ['sábado', 'domingo'].includes(diaSemana.toLowerCase());

    const t = await pool.query('SELECT * FROM turnos WHERE id=$1', [TURNO_ID_FIJO]);
    if (!t.rows.length) { console.error('[CRON] Turno fijo no encontrado'); return; }

    const s = await pool.query(
      'INSERT INTO turnos_sesion (turno_id, es_fin_de_semana) VALUES ($1,$2) RETURNING *',
      [TURNO_ID_FIJO, esFinDeSemana]
    );
    const sesion = { ...t.rows[0], ...s.rows[0], turno_nombre: t.rows[0].nombre };
    estadoTurno.activo      = true;
    estadoTurno.turno       = sesion;
    estadoTurno.asistencias = [];
    const esp = await pool.query('SELECT COUNT(*) FROM empleados WHERE activo = true');
    estadoTurno.esperados = parseInt(esp.rows[0].count);
    emitirEstado();
    console.log(`[CRON] Turno abierto automáticamente — fin de semana: ${esFinDeSemana}`);
  } catch(e) { console.error('[CRON] Error abriendo turno:', e.message); }
}

async function cerrarTurnoAutomatico() {
  try {
    if (!estadoTurno.activo) {
      console.log('[CRON] No hay turno activo para cerrar');
      return;
    }
    await pool.query(
      'UPDATE turnos_sesion SET cerrado=true, fecha_cierre=NOW() WHERE id=$1',
      [estadoTurno.turno.id]
    );
    estadoTurno.activo      = false;
    estadoTurno.turno       = null;
    estadoTurno.asistencias = [];
    tiempoExtraActivo       = false;
    await pool.query('UPDATE config SET tiempo_extra_activo=false');
    emitirEstado();
    io.emit('tiempo_extra_estado', { activo: false });
    console.log('[CRON] Turno cerrado automáticamente');
  } catch(e) { console.error('[CRON] Error cerrando turno:', e.message); }
}

// ── Arranque ─────────────────────────────────────────────────
async function arrancar() {
  await cargarConfig();
  await cargarEstadoTurno();
  server.listen(4002, () => {
    console.log('═══════════════════════════════════════');
    console.log(' CHECKIN BIOMÉTRICO v2 — Puerto 4002  ');
    console.log('═══════════════════════════════════════');
  });

  cron.schedule('45 6 * * *', abrirTurnoAutomatico, { timezone: 'America/Mexico_City' });
  cron.schedule('30 15 * * *', cerrarTurnoAutomatico, { timezone: 'America/Mexico_City' });
  console.log('[CRON] Programado: abrir 06:45 / cerrar 15:30 (America/Mexico_City)');
}

arrancar();
