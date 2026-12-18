import { DurableObject } from "cloudflare:workers";

export default {
  async fetch(request, env) {
    const upgrade = request.headers.get("Upgrade");
    if (!upgrade || upgrade.toLowerCase() !== "websocket") {
      return new Response("Film Gecesi Relay Calisiyor", { status: 200 });
    }

    // Tek oda yöneticisi Durable Object (C# uygulamasıyla %100 uyumlu)
    const id = env.ROOMS.idFromName("global-lobby");
    const stub = env.ROOMS.get(id);
    return stub.fetch(request);
  },
};

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx = ctx;
  }

  async fetch() {
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    // WebSocket Hibernation ile kabul et (boşta bile kopmaz, uyanınca bağlantılar korunur)
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ role: null, code: null });

    return new Response(null, { status: 101, webSocket: client });
  }

  getPeers(code) {
    let host = null;
    let client = null;
    for (const ws of this.ctx.getWebSockets()) {
      const meta = ws.deserializeAttachment() || {};
      if (meta.code !== code) continue;
      if (meta.role === "host") host = ws;
      else if (meta.role === "client") client = ws;
    }
    return { host, client };
  }

  sendSafe(ws, msg) {
    if (!ws) return;
    try { ws.send(msg); } catch (_) {}
  }

  webSocketMessage(ws, message) {
    const msg = typeof message === "string"
      ? message
      : new TextDecoder().decode(message);

    const meta = ws.deserializeAttachment() || { role: null, code: null };

    // İlk el sıkışma: HOST|KOD veya JOIN|KOD
    if (!meta.role) {
      if (msg.startsWith("HOST|")) {
        const code = msg.slice(5).trim().toUpperCase();
        if (!code) { this.sendSafe(ws, "ERR|Gecersiz oda kodu"); return; }

        const { host: oldHost, client } = this.getPeers(code);
        if (oldHost && oldHost !== ws) {
          try { oldHost.close(1000, "Replaced"); } catch (_) {}
        }

        ws.serializeAttachment({ role: "host", code });
        if (client) {
          this.sendSafe(ws, "PAIRED");
          this.sendSafe(client, "PAIRED");
        } else {
          this.sendSafe(ws, "WAIT|" + code);
        }
        return;
      }

      if (msg.startsWith("JOIN|")) {
        const code = msg.slice(5).trim().toUpperCase();
        if (!code) { this.sendSafe(ws, "ERR|Gecersiz oda kodu"); return; }

        const { host, client: oldClient } = this.getPeers(code);
        if (oldClient && oldClient !== ws) {
          try { oldClient.close(1000, "Replaced"); } catch (_) {}
        }

        ws.serializeAttachment({ role: "client", code });
        if (host) {
          this.sendSafe(host, "PAIRED");
          this.sendSafe(ws, "PAIRED");
        } else {
          this.sendSafe(ws, "WAIT_HOST|" + code);
        }
        return;
      }
      return;
    }

    // Eşleşmiş odada sadece 1. PC -> 2. PC aktarımı (2. PC link değiştiremez)
    if (meta.role === "host") {
      const { client } = this.getPeers(meta.code);
      this.sendSafe(client, msg);
    }
  }

  webSocketClose(ws) {
    this.notifyLeft(ws);
  }

  webSocketError(ws) {
    this.notifyLeft(ws);
  }

  notifyLeft(ws) {
    const meta = ws.deserializeAttachment() || {};
    if (!meta.code) return;
    const { host, client } = this.getPeers(meta.code);
    if (meta.role === "host" && client && client !== ws) {
      this.sendSafe(client, "PEER_LEFT");
    } else if (meta.role === "client" && host && host !== ws) {
      this.sendSafe(host, "PEER_LEFT");
    }
  }
}
