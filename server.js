const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = (process.env.UUID || '').toLowerCase();
const SUB_TOKEN = process.env.SUB_TOKEN || '';

function buildSub() {
  const nodes = [];
  if (process.env.US_DOMAIN) nodes.push({ host: process.env.US_DOMAIN, name: '美国加利福尼亚机房' });
  if (process.env.SG_DOMAIN) nodes.push({ host: process.env.SG_DOMAIN, name: '新加坡机房' });
  if (!nodes.length && process.env.RAILWAY_PUBLIC_DOMAIN) {
    nodes.push({ host: process.env.RAILWAY_PUBLIC_DOMAIN, name: process.env.NODE_NAME || 'Railway节点' });
  }
  const lines = nodes.map(n =>
    `vless://${UUID}@${n.host}:443?encryption=none&security=tls&type=ws&host=${n.host}&path=%2Fws#${encodeURIComponent(n.name)}`
  );
  return Buffer.from(lines.join('\n')).toString('base64');
}

const server = http.createServer((req, res) => {
  if (req.url === '/') { res.writeHead(200, {'Content-Type':'text/plain'}); res.end('ok'); }
  else if (req.url.startsWith('/sub')) {
    const u = new URL(req.url, 'http://x');
    const token = u.searchParams.get('token') || u.pathname.split('/')[2] || '';
    if (!SUB_TOKEN || token !== SUB_TOKEN) { res.writeHead(404); res.end('not found'); return; }
    res.writeHead(200, {'Content-Type':'text/plain'}); res.end(buildSub());
  }
  else { res.writeHead(404); res.end('not found'); }
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  let remote = null;
  let headerParsed = false;
  let buffer = Buffer.alloc(0);

  ws.on('message', (data) => {
    if (headerParsed) {
      if (remote && remote.writable) remote.write(data);
      return;
    }
    buffer = Buffer.concat([buffer, data]);
    // VLESS header: version(1) uuid(16) addonLen(1) addon command(1) port(2) addrType(1) addr
    if (buffer.length < 24) return;
    const version = buffer[0];
    const uuidBytes = buffer.slice(1, 17);
    const uuid = [...uuidBytes].map(b => b.toString(16).padStart(2, '0')).join('')
      .replace(/(.{8})(.{4})(.{4})(.{4})(.{12})/, '$1-$2-$3-$4-$5');
    if (uuid !== UUID) { ws.close(); return; }
    const addonLen = buffer[17];
    let offset = 18 + addonLen;
    if (buffer.length < offset + 4) return;
    const command = buffer[offset]; offset += 1;
    const port = buffer.readUInt16BE(offset); offset += 2;
    const addrType = buffer[offset]; offset += 1;
    let host;
    if (addrType === 1) { // IPv4
      if (buffer.length < offset + 4) return;
      host = [...buffer.slice(offset, offset + 4)].join('.'); offset += 4;
    } else if (addrType === 2) { // domain
      const len = buffer[offset]; offset += 1;
      if (buffer.length < offset + len) return;
      host = buffer.slice(offset, offset + len).toString(); offset += len;
    } else if (addrType === 3) { // IPv6
      if (buffer.length < offset + 16) return;
      const parts = [];
      for (let i = 0; i < 16; i += 2) parts.push(buffer.readUInt16BE(offset + i).toString(16));
      host = parts.join(':'); offset += 16;
    } else { ws.close(); return; }

    if (command !== 1) { ws.close(); return; } // TCP only
    headerParsed = true;
    const payload = buffer.slice(offset);
    buffer = Buffer.alloc(0);

    remote = net.connect(port, host, () => {
      ws.send(Buffer.from([version, 0]));
      if (payload.length) remote.write(payload);
    });
    remote.on('data', (chunk) => { if (ws.readyState === ws.OPEN) ws.send(chunk); });
    remote.on('error', () => { try { ws.close(); } catch {} });
    remote.on('close', () => { try { ws.close(); } catch {} });
  });

  ws.on('close', () => { if (remote) remote.destroy(); });
  ws.on('error', () => { if (remote) remote.destroy(); });
});

server.listen(PORT, () => console.log('listening on ' + PORT));
