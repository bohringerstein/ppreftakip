// SSE (Server-Sent Events) istemci kaydı + yayın. Panel buradan canlı beslenir.
const clients = new Set();

export function addClient(res, initialState) {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
    'Access-Control-Allow-Origin': '*',
  });
  res.write(`data: ${JSON.stringify(initialState)}\n\n`);
  clients.add(res);
  res.on('close', () => clients.delete(res));
}

export function broadcast(state) {
  const payload = `data: ${JSON.stringify(state)}\n\n`;
  for (const res of clients) {
    try { res.write(payload); } catch { clients.delete(res); }
  }
}

// Proxy/tarayıcı zaman aşımına karşı 25 sn'de bir yorum satırı.
setInterval(() => {
  for (const res of clients) {
    try { res.write(': keepalive\n\n'); } catch { clients.delete(res); }
  }
}, 25_000).unref();
