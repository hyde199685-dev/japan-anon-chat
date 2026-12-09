'use strict';
/**
 * 日本だけ匿名チャット（本物版）サーバー
 *
 * - 単一ポートで静的ファイル配信（public/）と WebSocket 中継を兼ねる
 * - 待機キューで2人をマッチングし、ペア間でのみテキストを中継する
 * - メッセージ本文は保存しない・ログに出力しない（メモリ上を素通りするだけ）
 *
 * 起動: node server.js   （PORT 環境変数でポート変更可、デフォルト 3000）
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUBLIC_DIR = path.join(__dirname, 'public');

const MAX_MESSAGE_LENGTH = 500;      // 1通の文字数上限
const RATE_LIMIT_COUNT = 5;          // レート制限：窓あたりのメッセージ数
const RATE_LIMIT_WINDOW_MS = 1000;   // レート制限の窓（1秒）
const TYPING_MIN_INTERVAL_MS = 300;  // typing イベントの最小間隔

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
};

// ---------- 静的ファイル配信 ----------
const httpServer = http.createServer((req, res) => {
  let urlPath;
  try {
    urlPath = decodeURIComponent(new URL(req.url, 'http://localhost').pathname);
  } catch {
    res.writeHead(400);
    return res.end('Bad Request');
  }
  if (urlPath === '/') urlPath = '/index.html';

  const filePath = path.normalize(path.join(PUBLIC_DIR, urlPath));
  if (!filePath.startsWith(PUBLIC_DIR)) {
    res.writeHead(403);
    return res.end('Forbidden');
  }
  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      return res.end('Not Found');
    }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(filePath)] || 'application/octet-stream' });
    res.end(data);
  });
});

// ---------- WebSocket / マッチング ----------
const wss = new WebSocketServer({ server: httpServer });

/** 待機キュー（未マッチのクライアント） */
const waitingQueue = [];
/** 接続中の全クライアント */
const clients = new Set();

function send(client, obj) {
  if (client && client.ws.readyState === client.ws.OPEN) {
    client.ws.send(JSON.stringify(obj));
  }
}

function broadcastOnlineCount() {
  const msg = JSON.stringify({ type: 'online', count: clients.size });
  for (const c of clients) {
    if (c.ws.readyState === c.ws.OPEN) c.ws.send(msg);
  }
}

function removeFromQueue(client) {
  const i = waitingQueue.indexOf(client);
  if (i !== -1) waitingQueue.splice(i, 1);
}

/** ペアを解消する。相手には partner_left を通知し、相手は idle 状態に戻る */
function dissolvePair(client, notifyPartner = true) {
  const partner = client.partner;
  client.partner = null;
  client.state = 'idle';
  if (partner) {
    partner.partner = null;
    partner.state = 'idle';
    if (notifyPartner) send(partner, { type: 'partner_left' });
  }
}

/** クライアントを待機キューに入れ、マッチできれば即ペアにする */
function enqueue(client) {
  removeFromQueue(client);
  // 切断済み・応答不能な接続がキューに残っていると永久にマッチしないため、掃除してから探す
  for (let i = waitingQueue.length - 1; i >= 0; i--) {
    const c = waitingQueue[i];
    if (c.ws.readyState !== c.ws.OPEN) waitingQueue.splice(i, 1);
  }
  // 相手候補：キュー内の他者で、直前に解消した相手とは即再マッチしない
  let idx = waitingQueue.findIndex((c) => c !== client && c.lastPartner !== client && client.lastPartner !== c);
  if (idx === -1) idx = waitingQueue.findIndex((c) => c !== client);
  if (idx === -1) {
    client.state = 'waiting';
    waitingQueue.push(client);
    send(client, { type: 'waiting' });
    return;
  }
  const partner = waitingQueue.splice(idx, 1)[0];
  client.partner = partner;
  partner.partner = client;
  client.state = 'paired';
  partner.state = 'paired';
  client.lastPartner = partner;
  partner.lastPartner = client;
  send(client, { type: 'matched', partner: { prefecture: partner.prefecture, mood: partner.mood } });
  send(partner, { type: 'matched', partner: { prefecture: client.prefecture, mood: client.mood } });
}

/** レート制限：直近1秒の送信数が上限未満なら true */
function rateLimitOk(client) {
  const now = Date.now();
  client.msgTimes = client.msgTimes.filter((t) => now - t < RATE_LIMIT_WINDOW_MS);
  if (client.msgTimes.length >= RATE_LIMIT_COUNT) return false;
  client.msgTimes.push(now);
  return true;
}

wss.on('connection', (ws) => {
  const client = {
    ws,
    state: 'idle', // idle | waiting | paired
    partner: null,
    lastPartner: null,
    prefecture: '',
    mood: '',
    msgTimes: [],
    lastTypingAt: 0,
    isAlive: true,
    gone: false,
    cleanup: null,
  };
  clients.add(client);
  broadcastOnlineCount();

  ws.on('pong', () => { client.isAlive = true; });

  ws.on('message', (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return; // 不正なJSONは無視
    }
    if (!data || typeof data.type !== 'string') return;

    switch (data.type) {
      case 'join': {
        if (client.state === 'paired') return;
        client.prefecture = String(data.prefecture || 'どこか').slice(0, 20);
        client.mood = String(data.mood || '').slice(0, 20);
        enqueue(client);
        break;
      }
      case 'message': {
        if (client.state !== 'paired' || !client.partner) return;
        if (typeof data.text !== 'string') return;
        const text = data.text.trim();
        if (!text || text.length > MAX_MESSAGE_LENGTH) return;
        if (!rateLimitOk(client)) return;
        // 本文は保存・ログ出力せず、そのまま相手へ中継するだけ
        // id は受信側の二重表示ガード用にそのまま中継する
        const mid = typeof data.id === 'string' ? data.id.slice(0, 64) : '';
        send(client.partner, { type: 'message', text, id: mid });
        break;
      }
      case 'typing': {
        if (client.state !== 'paired' || !client.partner) return;
        const now = Date.now();
        if (now - client.lastTypingAt < TYPING_MIN_INTERVAL_MS) return;
        client.lastTypingAt = now;
        send(client.partner, { type: 'typing' });
        break;
      }
      case 'skip': {
        // スキップした側は再キュー、相手には退出通知
        if (client.state === 'paired') dissolvePair(client, true);
        if (client.prefecture) enqueue(client);
        break;
      }
      case 'leave': {
        if (client.state === 'paired') dissolvePair(client, true);
        removeFromQueue(client);
        client.state = 'idle';
        break;
      }
      default:
        break;
    }
  });

  const onGone = () => {
    if (client.gone) return;
    client.gone = true;
    if (client.state === 'paired') dissolvePair(client, true);
    removeFromQueue(client);
    clients.delete(client);
    broadcastOnlineCount();
  };
  client.cleanup = onGone;
  ws.on('close', onGone);
  ws.on('error', onGone);
});

// ---------- 死活監視（ハートビート） ----------
// スマホのブラウザは、アプリを閉じたり画面を消したりしても WebSocket の
// 切断がサーバーに届かないことがある。応答のない接続を放置すると、
// 待機キューとオンライン人数に「幽霊」が溜まってマッチングが止まるため、
// 定期的に ping を送り、pong が返らない接続は掃除する。
const HEARTBEAT_INTERVAL_MS = 30000;
const heartbeatTimer = setInterval(() => {
  for (const c of [...clients]) {
    if (!c.isAlive) {
      if (c.cleanup) c.cleanup();
      try { c.ws.terminate(); } catch { /* noop */ }
      continue;
    }
    c.isAlive = false;
    try { c.ws.ping(); } catch { /* noop */ }
  }
}, HEARTBEAT_INTERVAL_MS);
heartbeatTimer.unref?.();

httpServer.listen(PORT, () => {
  console.log(`日本だけ匿名チャット サーバー起動: http://localhost:${PORT}`);
});
