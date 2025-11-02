// server.js
const WebSocket = require('ws');
const { v4: uuidv4 } = require('uuid');

const PORT = process.env.PORT || 3000; // ✅ دي أهم سطر
const wss = new WebSocket.Server({ port: PORT });

const rooms = new Map(); // roomId -> { players: Set(playerId) }
const players = new Map(); // playerId -> { ws, name, roomId }

console.log(`Server running on ws://0.0.0.0:${PORT}`);

function broadcastToRoom(roomId, messageObj) {
    const room = rooms.get(roomId);
    if (!room) return;
    for (const pid of room.players) {
        const p = players.get(pid);
        if (p && p.ws.readyState === WebSocket.OPEN) {
            p.ws.send(JSON.stringify(messageObj));
        }
    }
}

function safeSend(ws, obj) {
    if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(obj));
    }
}

wss.on('connection', (ws, req) => {
    const playerId = uuidv4();
    players.set(playerId, { ws, name: `Guest-${playerId.slice(0, 4)}`, roomId: null });
    console.log(`New connection: ${playerId} (total players: ${players.size})`);

    // send welcome + assigned id
    safeSend(ws, { type: 'welcome', payload: { playerId, name: players.get(playerId).name } });

    ws.on('message', (raw) => {
        let msg;
        try {
            msg = JSON.parse(raw.toString());
        } catch (e) {
            console.warn('Invalid JSON:', raw.toString());
            return;
        }

        const { type, payload } = msg;
        const player = players.get(playerId);
        if (!player) return;

        switch (type) {
            case 'set_name':
                player.name = payload?.name || player.name;
                safeSend(ws, { type: 'name_set', payload: { playerId, name: player.name } });
                break;

            case 'join_room':
                {
                    const roomId = payload?.roomId;
                    if (!roomId) {
                        safeSend(ws, { type: 'error', payload: { message: 'roomId required' } });
                        break;
                    }
                    // create room if needed
                    if (!rooms.has(roomId)) rooms.set(roomId, { players: new Set() });
                    rooms.get(roomId).players.add(playerId);
                    player.roomId = roomId;

                    broadcastToRoom(roomId, {
                        type: 'player_joined',
                        payload: { playerId, name: player.name, total: rooms.get(roomId).players.size }
                    });
                }
                break;

            case 'leave_room':
                {
                    const roomId = player.roomId;
                    if (roomId && rooms.has(roomId)) {
                        rooms.get(roomId).players.delete(playerId);
                        broadcastToRoom(roomId, {
                            type: 'player_left',
                            payload: { playerId, name: player.name, total: rooms.get(roomId).players.size }
                        });
                        player.roomId = null;
                        // remove room if empty
                        if (rooms.get(roomId).players.size === 0) rooms.delete(roomId);
                    }
                }
                break;

            case 'chat':
                {
                    const roomId = player.roomId;
                    if (!roomId) {
                        safeSend(ws, { type: 'error', payload: { message: 'You are not in a room' } });
                        break;
                    }
                    broadcastToRoom(roomId, {
                        type: 'chat',
                        payload: { playerId, name: player.name, text: payload?.text || '' }
                    });
                }
                break;

            case 'answer':
                {
                    const roomId = player.roomId;
                    if (!roomId) {
                        safeSend(ws, { type: 'error', payload: { message: 'You are not in a room' } });
                        break;
                    }
                    // هنا ممكن تدخل منطق حساب السكور أو الترتيب حسب الوقت
                    broadcastToRoom(roomId, {
                        type: 'player_answer',
                        payload: { playerId, name: player.name, answer: payload?.answer, timestamp: Date.now() }
                    });
                }
                break;

            default:
                safeSend(ws, { type: 'error', payload: { message: 'Unknown type' } });
        }
    });

    ws.on('close', () => {
        const p = players.get(playerId);
        const roomId = p?.roomId;
        console.log(`Connection closed: ${playerId}`);
        players.delete(playerId);
        if (roomId && rooms.has(roomId)) {
            rooms.get(roomId).players.delete(playerId);
            broadcastToRoom(roomId, { type: 'player_left', payload: { playerId, name: p.name, total: rooms.get(roomId).players.size } });
            if (rooms.get(roomId).players.size === 0) rooms.delete(roomId);
        }
    });

    ws.on('error', (err) => {
        console.warn('Socket error', err);
    });

    // heartbeat: ping client every 30s, expect pong
    ws.isAlive = true;
    ws.on('pong', () => { ws.isAlive = true; });
});

// ping interval to terminate dead sockets
const interval = setInterval(() => {
    wss.clients.forEach((ws) => {
        if (ws.isAlive === false) return ws.terminate();
        ws.isAlive = false;
        ws.ping(() => { });
    });
}, 30000);

wss.on('close', () => {
    clearInterval(interval);
});
