// Cloudflare Worker + Durable Object — Authoritative WebSocket Server for Online Ludo
const COLORS = ["yellow", "green", "red", "blue"];
const START_INDEX = { yellow: 0, green: 13, red: 26, blue: 39 };
const SAFE_INDICES = new Set([0, 8, 13, 21, 26, 34, 39, 47]);
const TURN_TIMEOUT_MS = 20000;
const ALLOWED_EMOJIS = new Set(["😂", "👏", "😮", "🔥", "😅"]);

function randUnit() {
  const arr = new Uint32Array(1);
  crypto.getRandomValues(arr);
  return arr[0] / 4294967296;
}
function randDie() {
  return Math.floor(randUnit() * 6) + 1;
}
function mainPathIdx(color, progress) {
  if (progress < 0 || progress > 50) return -1;
  return (START_INDEX[color] + progress) % 52;
}

function emptyStats() {
  const s = {};
  for (const c of COLORS) s[c] = { sixes: 0, captures: 0, capturedBy: 0 };
  return s;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const corsHeaders = {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type"
    };
    if (request.method === "OPTIONS") {
      return new Response(null, { headers: corsHeaders });
    }
    if (url.pathname.startsWith("/ws/")) {
      const roomCode = url.pathname.replace("/ws/", "").replace(/[^a-zA-Z0-9]/g, "").toUpperCase();
      if (!roomCode) return new Response("Missing room code", { status: 400, headers: corsHeaders });
      const id = env.LUDO_ROOM.idFromName(roomCode);
      return env.LUDO_ROOM.get(id).fetch(request);
    }
    return new Response(JSON.stringify({ ok: true, service: "Ludo Online Authoritative Server" }), {
      headers: { "Content-Type": "application/json", ...corsHeaders }
    });
  }
};

export class LudoRoom {
  constructor(state) {
    this.state = state;
    this.clients = new Map(); // ws -> { id, token, color, name }
    this.botTimer = null;
    this.turnTimer = null;
    this.room = this.createInitialRoom("");

    if (this.state && typeof this.state.blockConcurrencyWhile === "function" && this.state.storage) {
      this.state.blockConcurrencyWhile(async () => {
        try {
          const saved = await this.state.storage.get("room");
          if (saved && typeof saved === "object" && saved.seats) {
            this.room = saved;
            // After cold wake-up, mark all human seats temporarily disconnected until they reconnect
            for (const c of COLORS) {
              if (this.room.seats[c] && this.room.seats[c].type === "human") {
                this.room.seats[c].connected = false;
                this.room.seats[c].presence = "offline";
              }
            }
          }
        } catch (e) {}
      });
    }
  }

  saveRoom() {
    if (this.state && this.state.storage && typeof this.state.storage.put === "function") {
      try {
        const p = this.state.storage.put("room", this.room);
        if (p && typeof p.catch === "function") p.catch(() => {});
      } catch (e) {}
    }
  }

  createInitialRoom(code) {
    return {
      code,
      started: false,
      hostId: null,
      hostToken: null,
      maxPlayers: 4,
      seats: {
        yellow: { type: "empty", name: "Boş", playerId: null, token: null, isHost: false, connected: false, presence: "offline" },
        green:  { type: "empty", name: "Boş", playerId: null, token: null, isHost: false, connected: false, presence: "offline" },
        red:    { type: "empty", name: "Boş", playerId: null, token: null, isHost: false, connected: false, presence: "offline" },
        blue:   { type: "empty", name: "Boş", playerId: null, token: null, isHost: false, connected: false, presence: "offline" }
      },
      game: null
    };
  }

  publicSeats() {
    const out = {};
    for (const c of COLORS) {
      const s = this.room.seats[c];
      let presence = s.presence;
      if (s.type === "bot") presence = "away";
      else if (s.type === "human" && !presence) presence = s.connected ? "online" : "offline";
      out[c] = {
        type: s.type,
        name: s.name,
        isHost: !!s.isHost,
        connected: s.type === "human" ? !!s.connected : (s.type === "bot"),
        presence: presence || "offline",
        micOn: !!s.micOn
      };
    }
    return out;
  }

  publicRoom() {
    return {
      code: this.room.code,
      started: this.room.started,
      maxPlayers: this.room.maxPlayers,
      seats: this.publicSeats(),
      game: this.room.game
    };
  }

  clearBotTimer() {
    if (this.botTimer) {
      clearTimeout(this.botTimer);
      this.botTimer = null;
    }
  }

  clearTurnTimer() {
    if (this.turnTimer) {
      clearTimeout(this.turnTimer);
      this.turnTimer = null;
    }
    if (this.room.game) this.room.game.turnDeadline = null;
  }

  clearAllTimers() {
    this.clearBotTimer();
    this.clearTurnTimer();
  }

  broadcast(payload) {
    const raw = JSON.stringify(payload);
    for (const sock of this.clients.keys()) {
      try { sock.send(raw); } catch (e) {}
    }
  }

  broadcastRoom() {
    this.broadcast({ type: "room_update", room: this.publicRoom() });
  }

  sendToColor(targetColor, payload) {
    const raw = JSON.stringify(payload);
    for (const [sock, info] of this.clients.entries()) {
      if (info.color === targetColor) {
        try { sock.send(raw); } catch (e) {}
      }
    }
  }

  promoteNewHostIfNeeded(leavingColor) {
    const seat = leavingColor ? this.room.seats[leavingColor] : null;
    if (seat && !seat.isHost) return false;
    // Find another connected human player first, otherwise any human player
    let nextHostColor = COLORS.find(c => c !== leavingColor && this.room.seats[c].type === "human" && this.room.seats[c].connected);
    if (!nextHostColor) {
      nextHostColor = COLORS.find(c => c !== leavingColor && this.room.seats[c].type === "human");
    }
    if (seat) seat.isHost = false;
    if (nextHostColor) {
      const nextSeat = this.room.seats[nextHostColor];
      nextSeat.isHost = true;
      this.room.hostId = nextSeat.playerId;
      this.room.hostToken = nextSeat.token;
      this.saveRoom();
      return true;
    }
    this.room.hostId = null;
    this.room.hostToken = null;
    this.saveRoom();
    return false;
  }

  async fetch(request) {
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }
    const url = new URL(request.url);
    const code = url.pathname.replace("/ws/", "").toUpperCase();
    if (!this.room.code) this.room.code = code;

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();

    const clientId = crypto.randomUUID().slice(0, 8);
    this.clients.set(server, { id: clientId, token: null, color: null, name: "" });

    server.addEventListener("message", evt => {
      try {
        const msg = JSON.parse(evt.data);
        this.handleMessage(server, clientId, msg);
      } catch (e) {}
    });

    server.addEventListener("close", () => {
      const info = this.clients.get(server);
      this.clients.delete(server);
      if (!info || !info.color) return;
      const seat = this.room.seats[info.color];
      if (!seat || seat.playerId !== info.id) return;

      if (!this.room.started) {
        const wasHost = !!seat.isHost;
        this.room.seats[info.color] = { type: "empty", name: "Boş", playerId: null, token: null, isHost: false, connected: false, presence: "offline", micOn: false };
        if (wasHost) this.promoteNewHostIfNeeded(info.color);
        this.saveRoom();
        this.broadcastRoom();
      } else {
        seat.connected = false;
        seat.presence = "offline";
        seat.micOn = false;
        this.saveRoom();
        this.broadcastRoom();
      }
    });

    server.send(JSON.stringify({ type: "welcome", clientId, room: this.publicRoom() }));
    return new Response(null, { status: 101, webSocket: client });
  }

  initGameState() {
    this.clearAllTimers();
    const activePlayers = COLORS.filter(c => this.room.seats[c].type === "human" || this.room.seats[c].type === "bot");
    const tokens = {};
    const autoRoll = {};
    const doubleSixTarget = {};
    COLORS.forEach(c => {
      tokens[c] = [0, 1, 2, 3].map(i => ({ id: i, progress: -1 }));
      autoRoll[c] = this.room.seats[c].type === "bot";
      doubleSixTarget[c] = 6 + Math.floor(randUnit() * 11);
    });
    this.room.game = {
      activePlayers: activePlayers.length ? activePlayers : ["yellow"],
      currentPlayerIdx: 0,
      diceValue: 6,
      phase: "roll", // "roll" | "move" | "paused_rank" | "over"
      consecutiveSixes: 0,
      tokens,
      autoRoll,
      rollsWithoutActive: { yellow: 0, green: 0, red: 0, blue: 0 },
      totalRolls: { yellow: 0, green: 0, red: 0, blue: 0 },
      lastRoll: { yellow: 0, green: 0, red: 0, blue: 0 },
      gotDoubleSix: { yellow: false, green: false, red: false, blue: false },
      doubleSixTarget,
      rankings: [],
      stats: emptyStats(),
      winner: null,
      turnDeadline: null
    };
    this.saveRoom();
  }

  currentColor() {
    const g = this.room.game;
    if (!g || !g.activePlayers.length) return "yellow";
    return g.activePlayers[g.currentPlayerIdx];
  }

  advanceToNextUnfinishedPlayer() {
    const g = this.room.game;
    if (!g || !g.activePlayers.length) return;
    for (let step = 1; step <= g.activePlayers.length; step++) {
      const idx = (g.currentPlayerIdx + step) % g.activePlayers.length;
      const col = g.activePlayers[idx];
      if (!g.rankings.includes(col)) {
        g.currentPlayerIdx = idx;
        return;
      }
    }
  }

  scheduleHumanTurnTimeout() {
    this.clearTurnTimer();
    const g = this.room.game;
    if (!g || (g.phase !== "roll" && g.phase !== "move")) return;
    const cur = this.currentColor();
    if (this.room.seats[cur].type !== "human") return;

    g.turnDeadline = Date.now() + TURN_TIMEOUT_MS;
    this.saveRoom();
    this.turnTimer = setTimeout(() => {
      if (!this.room.game || this.currentColor() !== cur) return;
      if (this.room.seats[cur] && this.room.seats[cur].type === "human" && this.room.seats[cur].connected) {
        this.room.seats[cur].presence = "away";
        this.broadcastRoom();
      }
      if (g.phase === "roll") {
        this.performRoll(cur);
      } else if (g.phase === "move") {
        const movable = this.getMovable(cur, g.diceValue);
        if (movable.length > 0) {
          const best = this.chooseBestMove(cur, g.diceValue, movable);
          this.performMove(cur, best.id);
        }
      }
    }, TURN_TIMEOUT_MS);
  }

  rollForPlayer(color) {
    const g = this.room.game;
    g.totalRolls[color] = (g.totalRolls[color] || 0) + 1;
    let result;
    const hasActive = g.tokens[color].some(t => t.progress >= 0 && t.progress < 56);
    const hasBase = g.tokens[color].some(t => t.progress === -1);

    if (!hasActive && hasBase) {
      g.rollsWithoutActive[color] = (g.rollsWithoutActive[color] || 0) + 1;
      const attempt = g.rollsWithoutActive[color];
      const boost = { 1: 0.30, 2: 0.45, 3: 0.65, 4: 1.0 };
      const chance = boost[attempt] ?? 1.0;
      if (randUnit() < chance) {
        g.rollsWithoutActive[color] = 0;
        result = 6;
      } else {
        result = Math.floor(randUnit() * 5) + 1;
      }
    } else if (!g.gotDoubleSix[color] && g.totalRolls[color] >= g.doubleSixTarget[color]) {
      g.rollsWithoutActive[color] = 0;
      if (g.lastRoll[color] === 6) {
        result = 6;
      } else {
        const overdue = g.totalRolls[color] - g.doubleSixTarget[color];
        const startChance = Math.min(0.85, 0.28 + overdue * 0.14);
        result = randUnit() < startChance ? 6 : (Math.floor(randUnit() * 5) + 1);
      }
    } else {
      g.rollsWithoutActive[color] = 0;
      result = randDie();
    }

    if (g.lastRoll[color] === 6 && result === 6) g.gotDoubleSix[color] = true;
    g.lastRoll[color] = result;
    if (result === 6 && g.stats && g.stats[color]) g.stats[color].sixes += 1;
    return result;
  }

  getMovable(color, roll) {
    const g = this.room.game;
    const list = [];
    for (const t of g.tokens[color]) {
      if (t.progress === -1) {
        if (roll === 6) list.push(t);
      } else if (t.progress >= 0 && t.progress < 56) {
        if (t.progress + roll <= 56) list.push(t);
      }
    }
    return list;
  }

  chooseBestMove(color, roll, movable) {
    const g = this.room.game;
    let best = movable[0];
    let bestScore = -9999;
    for (const t of movable) {
      let score = 0;
      const nextProg = t.progress === -1 ? 0 : t.progress + roll;
      if (nextProg === 56) score += 1000;
      if (t.progress === -1 && roll === 6) score += 320;
      if (t.progress <= 50 && nextProg >= 51) score += 260;
      const nextIdx = mainPathIdx(color, nextProg);
      if (nextIdx >= 0 && !SAFE_INDICES.has(nextIdx)) {
        const hits = g.activePlayers.some(op =>
          op !== color && g.tokens[op].some(ot => mainPathIdx(op, ot.progress) === nextIdx)
        );
        if (hits) score += 600;
      }
      if (nextIdx >= 0 && SAFE_INDICES.has(nextIdx)) score += 90;
      score += nextProg * 2;
      if (score > bestScore) { bestScore = score; best = t; }
    }
    return best;
  }

  performRoll(color) {
    const g = this.room.game;
    if (!g || g.phase !== "roll" || this.currentColor() !== color) return;
    this.clearTurnTimer();

    const val = this.rollForPlayer(color);
    g.diceValue = val;
    g.consecutiveSixes = val === 6 ? (g.consecutiveSixes + 1) : 0;

    const movable = this.getMovable(color, val);
    const allInBase = g.tokens[color].every(t => t.progress === -1);
    const seatType = this.room.seats[color].type;

    if (movable.length === 0) {
      g.phase = "roll";
      g.consecutiveSixes = 0;
      g.turnDeadline = null;
      this.saveRoom();
      this.broadcast({
        type: "dice_rolled",
        color,
        value: val,
        movableIds: [],
        autoAdvance: true,
        state: g
      });
      this.clearBotTimer();
      this.botTimer = setTimeout(() => {
        this.advanceToNextUnfinishedPlayer();
        g.phase = "roll";
        this.scheduleNextActionIfNeeded();
        this.broadcast({ type: "turn_changed", currentPlayer: this.currentColor(), state: g });
      }, 1550);
      return;
    }

    g.phase = "move";
    let autoPick = null;
    if (val === 6 && allInBase) autoPick = movable[0].id;
    else if (movable.length === 1) autoPick = movable[0].id;
    else if (seatType === "bot") autoPick = this.chooseBestMove(color, val, movable).id;

    if (autoPick === null && seatType === "human") {
      g.turnDeadline = Date.now() + TURN_TIMEOUT_MS;
    } else {
      g.turnDeadline = null;
    }
    this.saveRoom();

    this.broadcast({
      type: "dice_rolled",
      color,
      value: val,
      movableIds: movable.map(t => t.id),
      autoAdvance: false,
      state: g
    });

    if (autoPick !== null) {
      this.clearBotTimer();
      this.botTimer = setTimeout(() => {
        this.performMove(color, autoPick);
      }, 1350);
    } else if (seatType === "human") {
      this.scheduleHumanTurnTimeout();
    }
  }

  performMove(color, tokenId) {
    const g = this.room.game;
    if (!g || g.phase !== "move" || this.currentColor() !== color) return;
    const movable = this.getMovable(color, g.diceValue);
    if (!movable.some(t => t.id === tokenId)) return;
    this.clearTurnTimer();

    const token = g.tokens[color][tokenId];
    const roll = g.diceValue;
    const fromProg = token.progress;
    let bonusTurn = (roll === 6);
    const captured = [];

    if (token.progress === -1) token.progress = 0;
    else token.progress += roll;

    if (token.progress === 56) bonusTurn = true;

    const landedIdx = mainPathIdx(color, token.progress);
    if (landedIdx >= 0 && !SAFE_INDICES.has(landedIdx)) {
      for (const op of g.activePlayers) {
        if (op === color) continue;
        for (const ot of g.tokens[op]) {
          if (mainPathIdx(op, ot.progress) === landedIdx) {
            bonusTurn = true;
            captured.push({ color: op, tokenId: ot.id });
            ot.progress = -1;
            if (g.stats && g.stats[color]) g.stats[color].captures += 1;
            if (g.stats && g.stats[op]) g.stats[op].capturedBy += 1;
          }
        }
      }
    }

    const finishedNow = g.tokens[color].every(t => t.progress === 56);
    let newlyRanked = null;
    let gameOver = false;

    if (finishedNow && !g.rankings.includes(color)) {
      g.rankings.push(color);
      newlyRanked = color;
      if (!g.winner) g.winner = color;

      const remaining = g.activePlayers.filter(c => !g.rankings.includes(c));
      if (remaining.length <= 1) {
        if (remaining.length === 1) g.rankings.push(remaining[0]);
        g.phase = "over";
        g.turnDeadline = null;
        gameOver = true;
      } else {
        // Pause briefly with ranking modal so host can decide to Continue for 2nd/3rd or Restart
        g.phase = "paused_rank";
        g.turnDeadline = null;
      }
    } else if (bonusTurn) {
      g.phase = "roll";
    } else {
      g.consecutiveSixes = 0;
      this.advanceToNextUnfinishedPlayer();
      g.phase = "roll";
    }

    this.saveRoom();
    this.broadcast({
      type: "token_moved",
      color,
      tokenId,
      fromProg,
      roll,
      captured,
      bonusTurn,
      newlyRanked,
      winner: gameOver ? g.winner : null,
      state: g
    });

    if (!gameOver && g.phase === "roll") {
      const animWait = (fromProg === -1 ? 350 : roll * 220) + (captured.length ? 480 : 0) + 260;
      this.clearBotTimer();
      this.botTimer = setTimeout(() => {
        this.scheduleNextActionIfNeeded();
      }, animWait);
    }
  }

  scheduleNextActionIfNeeded() {
    const g = this.room.game;
    if (!g || g.phase !== "roll") return;
    const cur = this.currentColor();
    const isBot = this.room.seats[cur].type === "bot";
    const hasAuto = !!g.autoRoll[cur];
    if (isBot || hasAuto) {
      this.clearTurnTimer();
      this.clearBotTimer();
      this.botTimer = setTimeout(() => {
        if (g.phase === "roll" && this.currentColor() === cur) {
          this.performRoll(cur);
        }
      }, isBot ? 520 : 480);
    } else {
      this.scheduleHumanTurnTimeout();
      this.broadcast({ type: "turn_changed", currentPlayer: cur, state: g });
    }
  }

  handleMessage(ws, clientId, msg) {
    const cInfo = this.clients.get(ws);
    if (!cInfo) return;

    if (msg.type === "create_room") {
      this.clearAllTimers();
      const token = crypto.randomUUID();
      this.room.hostId = clientId;
      this.room.hostToken = token;
      this.room.maxPlayers = Math.min(4, Math.max(2, Number(msg.maxPlayers) || 4));
      this.room.started = false;
      this.room.game = null;

      COLORS.forEach(c => {
        this.room.seats[c] = { type: "empty", name: "Boş", playerId: null, token: null, isHost: false, connected: false };
      });
      const hostName = (msg.name || "Qurucu").trim().slice(0, 18);
      this.room.seats.yellow = { type: "human", name: hostName, playerId: clientId, token, isHost: true, connected: true, presence: "online", micOn: false };
      cInfo.color = "yellow";
      cInfo.name = hostName;
      cInfo.token = token;

      if (msg.seats && typeof msg.seats === "object") {
        ["green", "red", "blue"].forEach(c => {
          if (msg.seats[c] === "bot") {
            this.room.seats[c] = { type: "bot", name: "Bot", playerId: null, token: null, isHost: false, connected: true, presence: "away", micOn: false };
          }
        });
      }
      this.saveRoom();
      ws.send(JSON.stringify({ type: "joined", color: "yellow", isHost: true, reconnectToken: token, room: this.publicRoom() }));
      this.broadcastRoom();
      return;
    }

    if (msg.type === "reconnect" && msg.reconnectToken) {
      const matchColor = COLORS.find(c => this.room.seats[c].token === msg.reconnectToken);
      if (matchColor) {
        const seat = this.room.seats[matchColor];
        seat.playerId = clientId;
        seat.connected = true;
        seat.presence = "online";
        cInfo.color = matchColor;
        cInfo.name = seat.name;
        cInfo.token = msg.reconnectToken;
        if (seat.isHost) this.room.hostId = clientId;
        this.saveRoom();
        ws.send(JSON.stringify({
          type: "reconnected",
          color: matchColor,
          isHost: !!seat.isHost,
          reconnectToken: msg.reconnectToken,
          room: this.publicRoom()
        }));
        this.broadcastRoom();
        return;
      }
      ws.send(JSON.stringify({ type: "error", message: "Sessiya tapılmadı." }));
      return;
    }

    if (msg.type === "join_room") {
      if (this.room.started) {
        ws.send(JSON.stringify({ type: "error", message: "Oyun artıq başlayıb!" }));
        return;
      }
      const name = (msg.name || "Oyunçu").trim().slice(0, 18);
      const open = COLORS.filter(c => this.room.seats[c].type === "empty");
      if (!open.length) {
        ws.send(JSON.stringify({ type: "error", message: "Masa doludur!" }));
        return;
      }
      const chosen = open[Math.floor(randUnit() * open.length)];
      const token = crypto.randomUUID();
      this.room.seats[chosen] = { type: "human", name, playerId: clientId, token, isHost: false, connected: true, presence: "online", micOn: false };
      cInfo.color = chosen;
      cInfo.name = name;
      cInfo.token = token;
      this.saveRoom();
      ws.send(JSON.stringify({ type: "joined", color: chosen, isHost: false, reconnectToken: token, room: this.publicRoom() }));
      this.broadcastRoom();
      return;
    }

    if (msg.type === "leave_room" && cInfo.color) {
      const seat = this.room.seats[cInfo.color];
      if (seat && seat.playerId === clientId) {
        if (!this.room.started) {
          const wasHost = !!seat.isHost;
          this.room.seats[cInfo.color] = { type: "empty", name: "Boş", playerId: null, token: null, isHost: false, connected: false };
          if (wasHost) this.promoteNewHostIfNeeded(cInfo.color);
        } else {
          seat.connected = false;
          seat.presence = "offline";
          seat.micOn = false;
          if (seat.isHost) this.promoteNewHostIfNeeded(cInfo.color);
        }
        cInfo.color = null;
        this.saveRoom();
        this.broadcastRoom();
      }
      return;
    }

    if (msg.type === "set_seat" && clientId === this.room.hostId && !this.room.started) {
      const c = msg.color;
      if (!COLORS.includes(c) || this.room.seats[c].type === "human") return;
      this.room.seats[c] = msg.seatType === "bot"
        ? { type: "bot", name: "Bot", playerId: null, token: null, isHost: false, connected: true }
        : { type: "empty", name: "Boş", playerId: null, token: null, isHost: false, connected: false };
      this.saveRoom();
      this.broadcastRoom();
      return;
    }

    if (msg.type === "replace_with_bot" && clientId === this.room.hostId && this.room.started && this.room.game) {
      const c = msg.color;
      if (!COLORS.includes(c) || !this.room.game.activePlayers.includes(c)) return;
      if (this.room.seats[c].isHost) return;
      const oldName = this.room.seats[c].name || "Oyunçu";
      this.room.seats[c] = { type: "bot", name: `${oldName} (Bot)`, playerId: null, token: null, isHost: false, connected: true, presence: "away", micOn: false };
      this.room.game.autoRoll[c] = true;
      this.saveRoom();
      this.broadcastRoom();
      if (this.currentColor() === c) {
        if (this.room.game.phase === "roll") {
          this.scheduleNextActionIfNeeded();
        } else if (this.room.game.phase === "move") {
          const movable = this.getMovable(c, this.room.game.diceValue);
          if (movable.length > 0) {
            const pick = this.chooseBestMove(c, this.room.game.diceValue, movable);
            this.performMove(c, pick.id);
          }
        }
      }
      return;
    }

    if (msg.type === "start_game" && clientId === this.room.hostId) {
      this.room.started = true;
      this.initGameState();
      this.broadcast({ type: "game_started", room: this.publicRoom() });
      this.scheduleNextActionIfNeeded();
      return;
    }

    if (msg.type === "restart_game" && clientId === this.room.hostId) {
      this.initGameState();
      this.broadcast({ type: "game_restarted", room: this.publicRoom() });
      this.scheduleNextActionIfNeeded();
      return;
    }

    if (msg.type === "continue_game" && clientId === this.room.hostId && this.room.game && this.room.game.phase === "paused_rank") {
      this.advanceToNextUnfinishedPlayer();
      this.room.game.phase = "roll";
      this.saveRoom();
      this.broadcast({ type: "turn_changed", currentPlayer: this.currentColor(), state: this.room.game });
      this.scheduleNextActionIfNeeded();
      return;
    }

    if (msg.type === "reaction" && cInfo.color && ALLOWED_EMOJIS.has(msg.emoji)) {
      this.broadcast({ type: "reaction", color: cInfo.color, emoji: msg.emoji });
      return;
    }

    if (msg.type === "presence_state" && cInfo.color) {
      const s = this.room.seats[cInfo.color];
      if (s && s.type === "human") {
        const next = msg.state === "away" ? "away" : "online";
        if (s.presence !== next) {
          s.presence = next;
          this.saveRoom();
          this.broadcastRoom();
        }
      }
      return;
    }

    if (msg.type === "voice_state" && cInfo.color) {
      const s = this.room.seats[cInfo.color];
      if (s && s.type === "human") {
        s.micOn = !!msg.micOn;
        this.broadcastRoom();
      }
      return;
    }

    if ((msg.type === "rtc_offer" || msg.type === "rtc_answer" || msg.type === "rtc_ice") && cInfo.color) {
      const payload = {
        type: msg.type,
        fromColor: cInfo.color,
        sdp: msg.sdp || null,
        candidate: msg.candidate || null
      };
      if (msg.toColor && COLORS.includes(msg.toColor)) {
        this.sendToColor(msg.toColor, payload);
      } else {
        for (const [sock, info] of this.clients.entries()) {
          if (sock !== ws && info.color) {
            try { sock.send(JSON.stringify(payload)); } catch (e) {}
          }
        }
      }
      return;
    }

    // Strict turn-ownership enforcement on server!
    if (msg.type === "roll_dice") {
      if (!this.room.started || !cInfo.color) return;
      if (this.currentColor() !== cInfo.color) return;
      if (this.room.seats[cInfo.color].presence !== "online") {
        this.room.seats[cInfo.color].presence = "online";
        this.broadcastRoom();
      }
      this.performRoll(cInfo.color);
      return;
    }

    if (msg.type === "move_token") {
      if (!this.room.started || !cInfo.color) return;
      if (this.currentColor() !== cInfo.color) return;
      if (this.room.seats[cInfo.color].presence !== "online") {
        this.room.seats[cInfo.color].presence = "online";
        this.broadcastRoom();
      }
      this.performMove(cInfo.color, Number(msg.tokenId));
      return;
    }

    if (msg.type === "toggle_autoroll") {
      if (!this.room.started || !cInfo.color || !this.room.game) return;
      this.room.game.autoRoll[cInfo.color] = !!msg.enabled;
      this.saveRoom();
      this.broadcast({ type: "autoroll_update", color: cInfo.color, enabled: !!msg.enabled });
      if (msg.enabled && this.currentColor() === cInfo.color && this.room.game.phase === "roll") {
        this.scheduleNextActionIfNeeded();
      }
      return;
    }
  }
}
