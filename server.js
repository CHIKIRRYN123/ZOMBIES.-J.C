const express = require('express'), fs = require('fs'), path = require('path'), http = require('http');
const { WebSocketServer } = require('ws');
const app = express();
app.set('trust proxy', 1);
app.use(express.json({ limit: '2kb' }));

const FILE = process.env.DATA_FILE || path.join(__dirname, 'scores.json');
let scores = [];
try { scores = JSON.parse(fs.readFileSync(FILE, 'utf8')); } catch (e) {}
const save = () => fs.writeFile(FILE, JSON.stringify(scores), () => {});
const last = new Map();

app.get('/api/scores', (req, res) => res.json(scores.slice(0, 20)));

app.post('/api/scores', (req, res) => {
  const now = Date.now();
  if (now - (last.get(req.ip) || 0) < 8000) return res.status(429).json({ error: 'espera unos segundos' });
  const { name, wave, kills } = req.body || {};
  const w = Math.floor(+wave), k = Math.floor(+kills);
  if (!(w >= 1 && w <= 200 && k >= 0 && k <= 20000)) return res.status(400).json({ error: 'datos no válidos' });
  const n = String(name || '').replace(/[<>&"'`]/g, '').trim().slice(0, 16) || 'Anónimo';
  if (last.size > 5000) last.clear();
  last.set(req.ip, now);
  scores.push({ n, w, k, t: now });
  scores.sort((a, b) => b.w - a.w || b.k - a.k);
  scores = scores.slice(0, 100);
  save();
  res.json(scores.slice(0, 20));
});

const pub = path.join(__dirname, 'public');
const home = fs.existsSync(path.join(pub, 'index.html')) ? path.join(pub, 'index.html') : path.join(__dirname, 'index.html');
app.get('/', (req, res) => res.sendFile(home));
app.use(express.static(pub));

// Cooperativo: el servidor solo reenvía mensajes. Una sala = 1 anfitrión (h) + hasta 3 invitados (g)
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 65536 });
const rooms = new Map();
const newCode = () => { let c; do { c = Math.random().toString(36).slice(2, 6).toUpperCase(); } while (rooms.has(c) || c.length < 4); return c; };
const tx = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };

wss.on('connection', ws => {
  ws.on('message', raw => {
    const txt = raw.toString();
    let m; try { m = JSON.parse(txt); } catch (e) { return; }
    if (m.t === 'host' && !ws.room) {
      const c = newCode(); rooms.set(c, { h: ws, g: [null, null, null] }); ws.room = c; ws.role = 'h';
      return tx(ws, { t: 'room', c });
    }
    if (m.t === 'join' && !ws.room) {
      const c = String(m.c || '').toUpperCase(), r = rooms.get(c);
      if (!r) return tx(ws, { t: 'err', m: 'Sala no encontrada' });
      const i = r.g.findIndex(x => !x);
      if (i < 0) return tx(ws, { t: 'err', m: 'La sala ya está llena' });
      r.g[i] = ws; ws.room = c; ws.role = 'g'; ws.slot = i + 1;
      tx(ws, { t: 'joined', id: ws.slot });
      return tx(r.h, { t: 'guest', id: ws.slot, on: 1 });
    }
    const r = rooms.get(ws.room); if (!r) return;
    if (ws.role === 'h') { for (const x of r.g) if (x && x.readyState === 1) x.send(txt); }
    else { m.u = ws.slot; tx(r.h, m); }
  });
  ws.on('close', () => {
    const r = rooms.get(ws.room); if (!r) return;
    if (ws.role === 'h') { for (const x of r.g) tx(x, { t: 'end' }); rooms.delete(ws.room); }
    else { r.g[ws.slot - 1] = null; tx(r.h, { t: 'guest', id: ws.slot, on: 0 }); }
  });
});
setInterval(() => wss.clients.forEach(c => c.ping()), 25000);
server.listen(process.env.PORT || 3000, () => console.log('Zona Muerta en marcha'));
