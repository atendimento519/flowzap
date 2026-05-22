/**
 * FlowZap Backend — server.js
 * Motor de automação de grupos WhatsApp usando Baileys
 *
 * Endpoints principais:
 * POST /api/connections          — Inicia nova conexão (gera QR)
 * GET  /api/connections          — Lista conexões ativas
 * DELETE /api/connections/:id    — Desconecta um número
 * GET  /api/groups               — Lista todos os grupos
 * POST /api/send                 — Envia mensagem para grupos
 * POST /api/schedule             — Agenda disparo
 * GET  /api/leads                — Lista leads com lead score
 * POST /api/groups/create        — Cria grupos automaticamente
 *
 * Socket.io events:
 * qr        — QR code base64 (client exibe para escanear)
 * connected — Número conectou com sucesso
 * message   — Nova mensagem recebida
 * member    — Membro entrou/saiu de grupo
 */

import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import cors from 'cors';
import { makeWASocket, useMultiFileAuthState, DisconnectReason, makeInMemoryStore } from '@whiskeysockets/baileys';
import { Boom } from '@hapi/boom';
import QRCode from 'qrcode';
import cron from 'node-cron';
import { v4 as uuidv4 } from 'uuid';
import pino from 'pino';
import 'dotenv/config';

// ─────────────────────────────────────────────────────────────
// CONFIG
// ─────────────────────────────────────────────────────────────
const PORT = process.env.PORT || 3001;
const logger = pino({ level: 'warn' }); // Silencioso — só erros importantes

// ─────────────────────────────────────────────────────────────
// SERVIDOR
// ─────────────────────────────────────────────────────────────
const app = express();
const httpServer = createServer(app);
const io = new Server(httpServer, {
  cors: { origin: '*' }
});

app.use(cors());
app.use(express.json());
app.use(express.static('../frontend'));

// ─────────────────────────────────────────────────────────────
// ARMAZENAMENTO EM MEMÓRIA (substituir por SQLite em produção)
// ─────────────────────────────────────────────────────────────
const connections = new Map();   // connectionId -> { socket, store, info }
const groups = new Map();        // groupId -> group info
const leads = new Map();         // phone -> lead info com score
const scheduledJobs = [];
const messageLog = [];

// ─────────────────────────────────────────────────────────────
// CORE: CRIAR CONEXÃO WHATSAPP
// ─────────────────────────────────────────────────────────────
async function createConnection(connectionId, socketId) {
  const authDir = `./auth/${connectionId}`;
  const { state, saveCreds } = await useMultiFileAuthState(authDir);

  const store = makeInMemoryStore({ logger });

  const sock = makeWASocket({
    auth: state,
    logger,
    printQRInTerminal: false,
    browser: ['FlowZap', 'Chrome', '1.0.0'],
    syncFullHistory: false,
  });

  store.bind(sock.ev);

  // ── QR CODE ──────────────────────────────────────────────
  sock.ev.on('connection.update', async (update) => {
    const { connection, lastDisconnect, qr } = update;

    if (qr) {
      const qrBase64 = await QRCode.toDataURL(qr, { width: 256, margin: 1 });
      io.to(socketId).emit('qr', { connectionId, qr: qrBase64 });
      console.log(`[QR] Conexão ${connectionId} aguardando escaneamento`);
    }

    if (connection === 'close') {
      const reason = new Boom(lastDisconnect?.error)?.output?.statusCode;
      const shouldReconnect = reason !== DisconnectReason.loggedOut;

      console.log(`[CONN] Desconectado: ${reason}. Reconectar: ${shouldReconnect}`);

      if (shouldReconnect) {
        // Aguarda 3s e tenta reconectar
        setTimeout(() => createConnection(connectionId, socketId), 3000);
      } else {
        connections.delete(connectionId);
        io.to(socketId).emit('disconnected', { connectionId });
      }
    }

    if (connection === 'open') {
      const info = {
        id: connectionId,
        phone: sock.user.id,
        name: sock.user.name || 'Sem nome',
        status: 'online',
        connectedAt: new Date().toISOString(),
        groupCount: 0
      };

      connections.set(connectionId, { sock, store, info });

      io.to(socketId).emit('connected', info);
      io.emit('connection_updated', { connectionId, status: 'online', info });

      console.log(`[CONN] Conectado: ${info.phone}`);

      // Carrega grupos ao conectar
      await syncGroups(connectionId);
    }
  });

  sock.ev.on('creds.update', saveCreds);

  // ── EVENTOS DE GRUPOS ─────────────────────────────────────
  sock.ev.on('groups.update', (updates) => {
    for (const update of updates) {
      if (groups.has(update.id)) {
        const g = groups.get(update.id);
        groups.set(update.id, { ...g, ...update });
      }
    }
    io.emit('groups_updated', Array.from(groups.values()));
  });

  sock.ev.on('group-participants.update', async (event) => {
    const { id: groupId, participants, action } = event;
    const group = groups.get(groupId);

    if (!group) return;

    if (action === 'add') {
      // Registra novos leads
      for (const phone of participants) {
        registerLead(phone, groupId, connectionId);
      }

      // Auto-preenche grupo se outro estiver lotado
      await checkAndRefillGroups(connectionId);

      io.emit('member_joined', { groupId, participants, groupName: group.subject });
    }

    if (action === 'remove' || action === 'leave') {
      for (const phone of participants) {
        updateLeadScore(phone, -5);
      }
      io.emit('member_left', { groupId, participants });
    }

    // Atualiza contagem
    const metadata = await sock.groupMetadata(groupId).catch(() => null);
    if (metadata) {
      groups.set(groupId, { ...group, participants: metadata.participants });
      io.emit('groups_updated', Array.from(groups.values()));
    }
  });

  // ── MENSAGENS RECEBIDAS ────────────────────────────────────
  sock.ev.on('messages.upsert', ({ messages, type }) => {
    if (type !== 'notify') return;

    for (const msg of messages) {
      if (!msg.message) continue;

      const isGroup = msg.key.remoteJid.endsWith('@g.us');
      const sender = msg.key.participant || msg.key.remoteJid;
      const text = msg.message?.conversation ||
                   msg.message?.extendedTextMessage?.text || '';

      if (isGroup) {
        // Aumenta score de quem interage
        updateLeadScore(sender, 2);
      }

      // Guarda no log
      messageLog.unshift({
        id: msg.key.id,
        from: sender,
        group: isGroup ? msg.key.remoteJid : null,
        text,
        timestamp: new Date().toISOString()
      });

      if (messageLog.length > 500) messageLog.pop();

      io.emit('new_message', {
        from: sender,
        group: msg.key.remoteJid,
        text: text.substring(0, 100),
        timestamp: new Date().toISOString()
      });
    }
  });

  return sock;
}

// ─────────────────────────────────────────────────────────────
// SINCRONIZAR GRUPOS
// ─────────────────────────────────────────────────────────────
async function syncGroups(connectionId) {
  const conn = connections.get(connectionId);
  if (!conn) return;

  try {
    const { sock } = conn;
    const groupList = await sock.groupFetchAllParticipating();

    for (const [jid, metadata] of Object.entries(groupList)) {
      groups.set(jid, {
        id: jid,
        name: metadata.subject,
        connectionId,
        participantCount: metadata.participants.length,
        maxParticipants: 512,
        participants: metadata.participants,
        createdAt: metadata.creation,
        inviteLink: null,
        score: calculateGroupScore(metadata.participants),
        status: metadata.participants.length >= 510 ? 'full' : 'active'
      });
    }

    conn.info.groupCount = Object.keys(groupList).length;
    io.emit('groups_synced', Array.from(groups.values()));
    console.log(`[GROUPS] ${Object.keys(groupList).length} grupos carregados para ${connectionId}`);

  } catch (err) {
    console.error('[GROUPS] Erro ao sincronizar grupos:', err.message);
  }
}

// ─────────────────────────────────────────────────────────────
// LEAD SCORING
// ─────────────────────────────────────────────────────────────
function registerLead(phone, groupId, connectionId) {
  if (!leads.has(phone)) {
    leads.set(phone, {
      phone,
      groupId,
      connectionId,
      score: 10,
      messageCount: 0,
      reactionCount: 0,
      joinedAt: new Date().toISOString(),
      tags: []
    });
  }
}

function updateLeadScore(phone, delta) {
  if (leads.has(phone)) {
    const lead = leads.get(phone);
    lead.score = Math.max(0, Math.min(100, lead.score + delta));
    if (delta > 0) lead.messageCount++;
    leads.set(phone, lead);
  }
}

function calculateGroupScore(participants) {
  return Math.min(100, Math.floor(50 + (participants.length / 512) * 50));
}

// ─────────────────────────────────────────────────────────────
// AUTO-FILL: GRUPOS CHEIOS CRIAM NOVOS
// ─────────────────────────────────────────────────────────────
async function checkAndRefillGroups(connectionId) {
  const conn = connections.get(connectionId);
  if (!conn) return;

  for (const [jid, group] of groups.entries()) {
    if (group.connectionId !== connectionId) continue;
    if (group.participantCount >= 510 && group.status !== 'full') {
      groups.set(jid, { ...group, status: 'full' });
      io.emit('group_full', { groupId: jid, groupName: group.name });

      // Cria automaticamente um novo grupo
      await createNewGroupAuto(connectionId, group.name);
    }
  }
}

async function createNewGroupAuto(connectionId, baseName) {
  const conn = connections.get(connectionId);
  if (!conn) return;

  try {
    const { sock } = conn;
    const suffix = String(Math.floor(Date.now() / 1000)).slice(-4);
    const newName = `${baseName.replace(/#\d+$/, '').trim()} #${suffix}`;

    const result = await sock.groupCreate(newName, [sock.user.id]);
    const newGroupId = result.id;

    const inviteCode = await sock.groupInviteCode(newGroupId);

    groups.set(newGroupId, {
      id: newGroupId,
      name: newName,
      connectionId,
      participantCount: 1,
      maxParticipants: 512,
      participants: [],
      score: 0,
      status: 'active',
      inviteLink: `https://chat.whatsapp.com/${inviteCode}`
    });

    io.emit('group_created', {
      id: newGroupId,
      name: newName,
      inviteLink: `https://chat.whatsapp.com/${inviteCode}`
    });

    console.log(`[AUTO] Grupo criado: ${newName}`);
    return newGroupId;

  } catch (err) {
    console.error('[AUTO] Erro ao criar grupo:', err.message);
  }
}

// ─────────────────────────────────────────────────────────────
// ENVIO DE MENSAGENS
// ─────────────────────────────────────────────────────────────
async function sendToGroups(connectionId, groupIds, content, type = 'text') {
  const conn = connections.get(connectionId);
  if (!conn) throw new Error('Conexão não encontrada');

  const { sock } = conn;
  const results = [];

  for (const groupId of groupIds) {
    try {
      let msg;

      if (type === 'text') {
        msg = await sock.sendMessage(groupId, { text: content });
      } else if (type === 'image') {
        msg = await sock.sendMessage(groupId, {
          image: { url: content.url },
          caption: content.caption || ''
        });
      } else if (type === 'video') {
        msg = await sock.sendMessage(groupId, {
          video: { url: content.url },
          caption: content.caption || ''
        });
      } else if (type === 'poll') {
        msg = await sock.sendMessage(groupId, {
          poll: {
            name: content.question,
            values: content.options,
            selectableCount: 1
          }
        });
      } else if (type === 'mention_all') {
        const group = groups.get(groupId);
        const mentions = group?.participants?.map(p => p.id) || [];
        const mentionText = mentions.map(m => `@${m.split('@')[0]}`).join(' ');
        msg = await sock.sendMessage(groupId, {
          text: `${content}\n\n${mentionText}`,
          mentions
        });
      }

      results.push({ groupId, success: true, msgId: msg?.key?.id });

      // Delay anti-spam entre grupos
      await sleep(1500 + Math.random() * 1000);

    } catch (err) {
      results.push({ groupId, success: false, error: err.message });
      console.error(`[SEND] Erro no grupo ${groupId}:`, err.message);
    }
  }

  return results;
}

function sleep(ms) {
  return new Promise(r => setTimeout(r, ms));
}

// ─────────────────────────────────────────────────────────────
// MENSAGEM DE BOAS-VINDAS AUTOMÁTICA
// ─────────────────────────────────────────────────────────────
function setupWelcomeMessage(connectionId, groupId, template) {
  const conn = connections.get(connectionId);
  if (!conn) return;

  conn.sock.ev.on('group-participants.update', async (event) => {
    if (event.id !== groupId || event.action !== 'add') return;

    for (const participant of event.participants) {
      const name = participant.split('@')[0];
      const personalizedMsg = template
        .replace('{nome}', name)
        .replace('{grupo}', groups.get(groupId)?.name || 'nosso grupo');

      await sleep(2000); // delay natural
      await conn.sock.sendMessage(groupId, { text: personalizedMsg });
    }
  });
}

// ─────────────────────────────────────────────────────────────
// ROTAS DA API
// ─────────────────────────────────────────────────────────────

// Criar nova conexão
app.post('/api/connections', (req, res) => {
  const connectionId = uuidv4();
  const { socketId } = req.body;

  if (!socketId) {
    return res.status(400).json({ error: 'socketId obrigatório' });
  }

  createConnection(connectionId, socketId);

  res.json({
    connectionId,
    message: 'Conexão iniciada. Aguardando QR Code via Socket.io.'
  });
});

// Listar conexões
app.get('/api/connections', (req, res) => {
  const list = [];
  for (const [id, conn] of connections.entries()) {
    list.push({ id, ...conn.info });
  }
  res.json(list);
});

// Desconectar
app.delete('/api/connections/:id', async (req, res) => {
  const conn = connections.get(req.params.id);
  if (!conn) return res.status(404).json({ error: 'Conexão não encontrada' });

  await conn.sock.logout();
  connections.delete(req.params.id);
  res.json({ success: true });
});

// Listar grupos
app.get('/api/groups', (req, res) => {
  const { connectionId, status } = req.query;
  let list = Array.from(groups.values());

  if (connectionId) list = list.filter(g => g.connectionId === connectionId);
  if (status) list = list.filter(g => g.status === status);

  // Ordena por score
  list.sort((a, b) => b.score - a.score);

  res.json(list);
});

// Criar grupo manualmente
app.post('/api/groups/create', async (req, res) => {
  const { connectionId, name, participants = [] } = req.body;

  try {
    const groupId = await createNewGroupAuto(connectionId, name);
    res.json({ success: true, groupId });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Obter link de convite
app.get('/api/groups/:id/invite', async (req, res) => {
  const conn = [...connections.values()].find(c =>
    groups.get(req.params.id)?.connectionId === c.info.id
  );

  if (!conn) return res.status(404).json({ error: 'Grupo não encontrado' });

  try {
    const code = await conn.sock.groupInviteCode(req.params.id);
    res.json({ inviteLink: `https://chat.whatsapp.com/${code}` });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Enviar mensagem agora
app.post('/api/send', async (req, res) => {
  const { connectionId, groupIds, content, type = 'text' } = req.body;

  if (!connectionId || !groupIds?.length || !content) {
    return res.status(400).json({ error: 'connectionId, groupIds e content são obrigatórios' });
  }

  try {
    const results = await sendToGroups(connectionId, groupIds, content, type);
    const success = results.filter(r => r.success).length;
    res.json({ sent: success, total: groupIds.length, results });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Agendar disparo
app.post('/api/schedule', (req, res) => {
  const { connectionId, groupIds, content, type, cronExpression, runAt } = req.body;
  const jobId = uuidv4();

  let job;

  if (cronExpression) {
    job = cron.schedule(cronExpression, async () => {
      await sendToGroups(connectionId, groupIds, content, type);
      console.log(`[CRON] Job ${jobId} executado`);
    });
  } else if (runAt) {
    const delay = new Date(runAt) - new Date();
    if (delay > 0) {
      const timer = setTimeout(async () => {
        await sendToGroups(connectionId, groupIds, content, type);
        console.log(`[SCHEDULE] Job ${jobId} executado no horário`);
      }, delay);

      scheduledJobs.push({ id: jobId, type: 'timeout', timer, connectionId, groupIds, content, runAt });
    }
  }

  if (job) {
    scheduledJobs.push({ id: jobId, type: 'cron', job, connectionId, groupIds, content, cronExpression });
  }

  res.json({ jobId, message: 'Disparo agendado com sucesso' });
});

// Listar agendamentos
app.get('/api/schedule', (req, res) => {
  res.json(scheduledJobs.map(j => ({
    id: j.id,
    type: j.type,
    connectionId: j.connectionId,
    groupCount: j.groupIds?.length || 0,
    contentPreview: typeof j.content === 'string' ? j.content.substring(0, 60) : 'Mídia',
    runAt: j.runAt || j.cronExpression
  })));
});

// Cancelar agendamento
app.delete('/api/schedule/:id', (req, res) => {
  const idx = scheduledJobs.findIndex(j => j.id === req.params.id);
  if (idx === -1) return res.status(404).json({ error: 'Job não encontrado' });

  const job = scheduledJobs[idx];
  if (job.type === 'cron') job.job.destroy();
  if (job.type === 'timeout') clearTimeout(job.timer);

  scheduledJobs.splice(idx, 1);
  res.json({ success: true });
});

// Lead scoring
app.get('/api/leads', (req, res) => {
  const { minScore, groupId, limit = 100 } = req.query;
  let list = Array.from(leads.values());

  if (minScore) list = list.filter(l => l.score >= parseInt(minScore));
  if (groupId) list = list.filter(l => l.groupId === groupId);

  list.sort((a, b) => b.score - a.score);
  list = list.slice(0, parseInt(limit));

  res.json({
    total: list.length,
    leads: list
  });
});

// Exportar leads
app.get('/api/leads/export', (req, res) => {
  const list = Array.from(leads.values()).sort((a, b) => b.score - a.score);
  const csv = [
    'phone,score,messageCount,groupId,joinedAt',
    ...list.map(l =>
      `${l.phone},${l.score},${l.messageCount},${l.groupId},${l.joinedAt}`
    )
  ].join('\n');

  res.setHeader('Content-Type', 'text/csv');
  res.setHeader('Content-Disposition', 'attachment; filename="leads.csv"');
  res.send(csv);
});

// Configurar boas-vindas
app.post('/api/groups/:id/welcome', (req, res) => {
  const { connectionId, template } = req.body;
  setupWelcomeMessage(connectionId, req.params.id, template);
  res.json({ success: true });
});

// Status geral
app.get('/api/status', (req, res) => {
  res.json({
    connections: connections.size,
    groups: groups.size,
    leads: leads.size,
    scheduledJobs: scheduledJobs.length,
    messagesLogged: messageLog.length,
    uptime: process.uptime()
  });
});

// ─────────────────────────────────────────────────────────────
// SOCKET.IO
// ─────────────────────────────────────────────────────────────
io.on('connection', (socket) => {
  console.log(`[SOCKET] Cliente conectado: ${socket.id}`);

  socket.on('subscribe_groups', () => {
    socket.join('groups_room');
    socket.emit('groups_list', Array.from(groups.values()));
  });

  socket.on('subscribe_leads', () => {
    socket.join('leads_room');
  });

  socket.on('disconnect', () => {
    console.log(`[SOCKET] Cliente desconectado: ${socket.id}`);
  });
});

// ─────────────────────────────────────────────────────────────
// START
// ─────────────────────────────────────────────────────────────
httpServer.listen(PORT, () => {
  console.log(`
  ╔════════════════════════════════════╗
  ║     FlowZap Backend v1.0           ║
  ║     Rodando em :${PORT}              ║
  ╚════════════════════════════════════╝

  API:    http://localhost:${PORT}/api
  Status: http://localhost:${PORT}/api/status
  `);
});
