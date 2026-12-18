const http = require('http');
const path = require('path');
const crypto = require('crypto');
const express = require('express');
const { Server } = require('socket.io');
const sqlite3 = require('sqlite3');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const { Chess } = require('chess.js');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = process.env.PORT || 3000;
const JWT_SECRET = process.env.JWT_SECRET || 'dev-secret-key';
const DB_PATH = path.join(__dirname, 'chess.db');

const db = new sqlite3.Database(DB_PATH);

function dbRun(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, function (err) {
      if (err) return reject(err);
      resolve({ lastID: this.lastID, changes: this.changes });
    });
  });
}

function dbGet(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (err, row) => {
      if (err) return reject(err);
      resolve(row);
    });
  });
}

function dbAll(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, params, (err, rows) => {
      if (err) return reject(err);
      resolve(rows);
    });
  });
}

async function initDb() {
  await dbRun(`
    CREATE TABLE IF NOT EXISTS users (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      username TEXT UNIQUE NOT NULL,
      password_hash TEXT NOT NULL
    )
  `);

  await dbRun(`
    CREATE TABLE IF NOT EXISTS friends (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      requester_id INTEGER NOT NULL,
      addressee_id INTEGER NOT NULL,
      status TEXT NOT NULL DEFAULT 'pending',
      created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
      UNIQUE(requester_id, addressee_id)
    )
  `);

  await dbRun(`
    CREATE UNIQUE INDEX IF NOT EXISTS idx_friends_pair
    ON friends (MIN(requester_id, addressee_id), MAX(requester_id, addressee_id))
  `);
}

// Real-time multiplayer state
const onlineUsers = new Map(); // userId -> { socketId, username }
const matchmakingQueue = []; // [{ userId, username, socketId }]
const activeGames = new Map(); // roomId -> { roomId, chess, white, black }
const pendingInvites = new Map(); // `${fromUserId}->${targetUserId}` -> { fromUserId, fromUsername, targetUserId }

function getActiveGameByUserId(userId) {
  for (const game of activeGames.values()) {
    if (game.white.userId === userId || game.black.userId === userId) {
      return game;
    }
  }
  return null;
}

function removeFromQueue(userId) {
  for (let i = matchmakingQueue.length - 1; i >= 0; i--) {
    if (matchmakingQueue[i].userId === userId) {
      matchmakingQueue.splice(i, 1);
    }
  }
}

function cleanupInvitesForUser(userId) {
  for (const [key, invite] of pendingInvites.entries()) {
    if (invite.fromUserId === userId || invite.targetUserId === userId) {
      pendingInvites.delete(key);
    }
  }
}

async function getAcceptedFriendIds(userId) {
  const rows = await dbAll(
    `
      SELECT
        CASE
          WHEN requester_id = ? THEN addressee_id
          ELSE requester_id
        END AS friend_id
      FROM friends
      WHERE status = 'accepted' AND (requester_id = ? OR addressee_id = ?)
    `,
    [userId, userId, userId]
  );
  return rows.map((row) => row.friend_id);
}

async function broadcastFriendStatus(userId, isOnline) {
  try {
    const friendIds = await getAcceptedFriendIds(userId);
    for (const friendId of friendIds) {
      const friendOnline = onlineUsers.get(friendId);
      if (friendOnline) {
        io.to(friendOnline.socketId).emit('friendStatus', {
          userId,
          online: isOnline
        });
      }
    }
  } catch (err) {
    console.error('Error broadcasting friend status:', err);
  }
}

function notifyFriendListChanged(userId) {
  const entry = onlineUsers.get(userId);
  if (entry) {
    io.to(entry.socketId).emit('friendUpdated');
  }
}

function getGameStatus(chess) {
  if (chess.isCheckmate()) {
    const winner = chess.turn() === 'w' ? 'b' : 'w';
    return { status: 'checkmate', reason: 'Checkmate', isGameOver: true, winner };
  }
  if (chess.isStalemate()) {
    return { status: 'draw', reason: 'Stalemate', isGameOver: true, winner: null };
  }
  if (chess.isThreefoldRepetition()) {
    return { status: 'draw', reason: 'Threefold repetition', isGameOver: true, winner: null };
  }
  if (chess.isInsufficientMaterial()) {
    return { status: 'draw', reason: 'Insufficient material', isGameOver: true, winner: null };
  }
  if (chess.isDraw()) {
    return { status: 'draw', reason: '50-move rule', isGameOver: true, winner: null };
  }
  if (chess.inCheck()) {
    return { status: 'check', reason: null, isGameOver: false, winner: null };
  }
  return { status: 'playing', reason: null, isGameOver: false, winner: null };
}

function createGameRoom(playerA, playerB) {
  const roomId = crypto.randomUUID();
  const aIsWhite = Math.random() < 0.5;
  const white = aIsWhite ? playerA : playerB;
  const black = aIsWhite ? playerB : playerA;
  const chess = new Chess();

  activeGames.set(roomId, { roomId, chess, white, black });

  const whiteSocket = io.sockets.sockets.get(white.socketId);
  const blackSocket = io.sockets.sockets.get(black.socketId);
  if (whiteSocket) whiteSocket.join(roomId);
  if (blackSocket) blackSocket.join(roomId);

  io.to(white.socketId).emit('matchFound', {
    roomId,
    color: 'w',
    opponentUsername: black.username,
    fen: chess.fen()
  });

  io.to(black.socketId).emit('matchFound', {
    roomId,
    color: 'b',
    opponentUsername: white.username,
    fen: chess.fen()
  });
}

function cleanupGameRoom(game) {
  activeGames.delete(game.roomId);
  const whiteSocket = io.sockets.sockets.get(game.white.socketId);
  const blackSocket = io.sockets.sockets.get(game.black.socketId);
  if (whiteSocket) whiteSocket.leave(game.roomId);
  if (blackSocket) blackSocket.leave(game.roomId);
}

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

app.get('/vendor/chess.js', (req, res) => {
  res.sendFile(path.join(__dirname, 'node_modules/chess.js/dist/esm/chess.js'));
});

app.use((err, req, res, next) => {
  if (err instanceof SyntaxError && err.status === 400 && 'body' in err) {
    return res.status(400).json({ error: 'Invalid JSON request body.' });
  }
  next(err);
});

function validateCredentials(username, password) {
  if (typeof username !== 'string' || typeof password !== 'string') {
    return { error: 'Username and password are required.' };
  }

  const trimmedUsername = username.trim();
  if (!trimmedUsername) {
    return { error: 'Username is required.' };
  }
  if (trimmedUsername.length < 3 || trimmedUsername.length > 30) {
    return { error: 'Username must be between 3 and 30 characters.' };
  }
  if (!/^[a-zA-Z0-9_-]+$/.test(trimmedUsername)) {
    return {
      error: 'Username may only contain letters, numbers, underscores, and hyphens.'
    };
  }

  if (password.length < 6) {
    return { error: 'Password must be at least 6 characters long.' };
  }
  if (password.length > 128) {
    return { error: 'Password must be 128 characters or fewer.' };
  }

  return { username: trimmedUsername, password };
}

function authenticateToken(req, res, next) {
  const authHeader = req.headers.authorization;
  if (!authHeader || typeof authHeader !== 'string') {
    return res.status(401).json({ error: 'Authorization header is required.' });
  }

  const [scheme, token] = authHeader.split(' ');
  if (!scheme || scheme.toLowerCase() !== 'bearer' || !token) {
    return res.status(401).json({ error: 'Invalid Authorization Bearer token.' });
  }

  try {
    const payload = jwt.verify(token, JWT_SECRET);
    req.user = payload;
    next();
  } catch (err) {
    return res.status(401).json({ error: 'Invalid or expired token.' });
  }
}

app.post('/api/register', async (req, res) => {
  try {
    const { username: rawUsername, password: rawPassword } = req.body || {};
    const validated = validateCredentials(rawUsername, rawPassword);
    if (validated.error) {
      return res.status(400).json({ error: validated.error });
    }

    const { username, password } = validated;
    const existing = await dbGet('SELECT id FROM users WHERE username = ?', [username]);
    if (existing) {
      return res.status(409).json({ error: 'Username is already taken.' });
    }

    const passwordHash = await bcrypt.hash(password, 10);
    const result = await dbRun(
      'INSERT INTO users (username, password_hash) VALUES (?, ?)',
      [username, passwordHash]
    );

    return res.status(201).json({
      message: 'Account created successfully.',
      id: result.lastID,
      username
    });
  } catch (err) {
    if (err && err.code === 'SQLITE_CONSTRAINT') {
      return res.status(409).json({ error: 'Username is already taken.' });
    }
    console.error('Register error:', err);
    return res.status(500).json({ error: 'Internal server error.' });
  }
});

app.post('/api/login', async (req, res) => {
  try {
    const { username: rawUsername, password } = req.body || {};
    if (typeof rawUsername !== 'string' || typeof password !== 'string') {
      return res.status(400).json({ error: 'Username and password are required.' });
    }

    const username = rawUsername.trim();
    if (!username || !password) {
      return res.status(400).json({ error: 'Username and password are required.' });
    }

    const user = await dbGet(
      'SELECT id, username, password_hash FROM users WHERE username = ?',
      [username]
    );
    if (!user) {
      return res.status(401).json({ error: 'Invalid username or password.' });
    }

    const passwordMatches = await bcrypt.compare(password, user.password_hash);
    if (!passwordMatches) {
      return res.status(401).json({ error: 'Invalid username or password.' });
    }

    const token = jwt.sign(
      { id: user.id, username: user.username },
      JWT_SECRET,
      { expiresIn: '7d' }
    );

    return res.json({
      token,
      username: user.username
    });
  } catch (err) {
    console.error('Login error:', err);
    return res.status(500).json({ error: 'Internal server error.' });
  }
});

app.get('/api/me', authenticateToken, async (req, res) => {
  try {
    const user = await dbGet(
      'SELECT id, username FROM users WHERE id = ?',
      [req.user.id]
    );
    if (!user) {
      return res.status(401).json({ error: 'User no longer exists.' });
    }

    return res.json({
      id: user.id,
      username: user.username
    });
  } catch (err) {
    console.error('Get /api/me error:', err);
    return res.status(500).json({ error: 'Internal server error.' });
  }
});

// Friends REST API
app.post('/api/friends/request', authenticateToken, async (req, res) => {
  try {
    const rawUsername = req.body?.username;
    if (typeof rawUsername !== 'string' || !rawUsername.trim()) {
      return res.status(400).json({ error: 'Target username is required.' });
    }

    const targetUsername = rawUsername.trim();
    const targetUser = await dbGet(
      'SELECT id, username FROM users WHERE username = ?',
      [targetUsername]
    );

    if (!targetUser) {
      return res.status(404).json({ error: 'User not found.' });
    }

    if (targetUser.id === req.user.id) {
      return res.status(400).json({ error: 'You cannot send a friend request to yourself.' });
    }

    const existing = await dbGet(
      `
        SELECT id, requester_id, addressee_id, status
        FROM friends
        WHERE (requester_id = ? AND addressee_id = ?)
           OR (requester_id = ? AND addressee_id = ?)
      `,
      [req.user.id, targetUser.id, targetUser.id, req.user.id]
    );

    if (existing) {
      if (existing.status === 'accepted') {
        return res.status(409).json({ error: 'You are already friends with this user.' });
      }
      if (existing.requester_id === req.user.id) {
        return res.status(409).json({ error: 'Friend request already sent.' });
      }
      return res.status(409).json({
        error: 'This user has already sent you a friend request. Check your incoming requests.'
      });
    }

    const result = await dbRun(
      'INSERT INTO friends (requester_id, addressee_id, status) VALUES (?, ?, ?)',
      [req.user.id, targetUser.id, 'pending']
    );

    notifyFriendListChanged(targetUser.id);

    return res.status(201).json({
      message: 'Friend request sent.',
      request: {
        id: result.lastID,
        userId: targetUser.id,
        username: targetUser.username,
        status: 'pending'
      }
    });
  } catch (err) {
    if (err && err.code === 'SQLITE_CONSTRAINT') {
      return res.status(409).json({ error: 'Friend request already exists.' });
    }
    console.error('Friend request error:', err);
    return res.status(500).json({ error: 'Internal server error.' });
  }
});

app.post('/api/friends/accept', authenticateToken, async (req, res) => {
  try {
    const requestId = Number(req.body?.requestId);
    if (!Number.isInteger(requestId) || requestId <= 0) {
      return res.status(400).json({ error: 'Valid requestId is required.' });
    }

    const request = await dbGet(
      'SELECT id, requester_id, addressee_id, status FROM friends WHERE id = ?',
      [requestId]
    );
    if (!request) {
      return res.status(404).json({ error: 'Friend request not found.' });
    }
    if (request.addressee_id !== req.user.id) {
      return res.status(403).json({ error: 'Not authorized to accept this request.' });
    }
    if (request.status !== 'pending') {
      return res.status(400).json({ error: 'Friend request is no longer pending.' });
    }

    await dbRun("UPDATE friends SET status = 'accepted' WHERE id = ?", [requestId]);
    notifyFriendListChanged(request.requester_id);

    return res.json({ message: 'Friend request accepted.' });
  } catch (err) {
    console.error('Accept friend error:', err);
    return res.status(500).json({ error: 'Internal server error.' });
  }
});

app.post('/api/friends/decline', authenticateToken, async (req, res) => {
  try {
    const requestId = Number(req.body?.requestId);
    if (!Number.isInteger(requestId) || requestId <= 0) {
      return res.status(400).json({ error: 'Valid requestId is required.' });
    }

    const request = await dbGet(
      'SELECT id, requester_id, addressee_id, status FROM friends WHERE id = ?',
      [requestId]
    );
    if (!request) {
      return res.status(404).json({ error: 'Friend request not found.' });
    }
    if (request.addressee_id !== req.user.id) {
      return res.status(403).json({ error: 'Not authorized to decline this request.' });
    }
    if (request.status !== 'pending') {
      return res.status(400).json({ error: 'Friend request is no longer pending.' });
    }

    await dbRun('DELETE FROM friends WHERE id = ?', [requestId]);
    notifyFriendListChanged(request.requester_id);

    return res.json({ message: 'Friend request declined.' });
  } catch (err) {
    console.error('Decline friend error:', err);
    return res.status(500).json({ error: 'Internal server error.' });
  }
});

app.get('/api/friends', authenticateToken, async (req, res) => {
  try {
    const acceptedRows = await dbAll(
      `
        SELECT
          f.id AS friendship_id,
          u.id AS user_id,
          u.username AS username
        FROM friends f
        JOIN users u
          ON u.id = CASE
            WHEN f.requester_id = ? THEN f.addressee_id
            ELSE f.requester_id
          END
        WHERE f.status = 'accepted'
          AND (f.requester_id = ? OR f.addressee_id = ?)
        ORDER BY u.username COLLATE NOCASE ASC
      `,
      [req.user.id, req.user.id, req.user.id]
    );

    const friends = acceptedRows.map((row) => ({
      friendshipId: row.friendship_id,
      id: row.user_id,
      username: row.username,
      online: onlineUsers.has(row.user_id)
    }));

    const incomingRows = await dbAll(
      `
        SELECT
          f.id AS request_id,
          u.id AS user_id,
          u.username AS username,
          f.created_at AS created_at
        FROM friends f
        JOIN users u ON u.id = f.requester_id
        WHERE f.status = 'pending' AND f.addressee_id = ?
        ORDER BY f.created_at DESC
      `,
      [req.user.id]
    );

    const incomingRequests = incomingRows.map((row) => ({
      requestId: row.request_id,
      userId: row.user_id,
      username: row.username,
      createdAt: row.created_at
    }));

    const outgoingRows = await dbAll(
      `
        SELECT
          f.id AS request_id,
          u.id AS user_id,
          u.username AS username,
          f.created_at AS created_at
        FROM friends f
        JOIN users u ON u.id = f.addressee_id
        WHERE f.status = 'pending' AND f.requester_id = ?
        ORDER BY f.created_at DESC
      `,
      [req.user.id]
    );

    const outgoingRequests = outgoingRows.map((row) => ({
      requestId: row.request_id,
      userId: row.user_id,
      username: row.username,
      createdAt: row.created_at
    }));

    return res.json({
      friends,
      incomingRequests,
      outgoingRequests
    });
  } catch (err) {
    console.error('Get friends error:', err);
    return res.status(500).json({ error: 'Internal server error.' });
  }
});

// Socket.IO authentication & events
io.use(async (socket, next) => {
  try {
    const token = socket.handshake.auth && socket.handshake.auth.token;
    if (!token || typeof token !== 'string') {
      return next(new Error('Unauthorized: missing token'));
    }

    const payload = jwt.verify(token, JWT_SECRET);
    const user = await dbGet('SELECT id, username FROM users WHERE id = ?', [payload.id]);
    if (!user) {
      return next(new Error('Unauthorized: user not found'));
    }

    socket.user = { id: user.id, username: user.username };
    next();
  } catch (err) {
    return next(new Error('Unauthorized: invalid token'));
  }
});

io.on('connection', (socket) => {
  const user = socket.user;

  onlineUsers.set(user.id, { socketId: socket.id, username: user.username });
  broadcastFriendStatus(user.id, true);

  socket.on('findMatch', () => {
    if (getActiveGameByUserId(user.id)) {
      socket.emit('matchError', { message: 'You are already in an active match.' });
      return;
    }

    removeFromQueue(user.id);

    let opponent = null;
    while (matchmakingQueue.length > 0) {
      const candidate = matchmakingQueue.shift();
      const liveEntry = onlineUsers.get(candidate.userId);
      if (
        candidate.userId !== user.id &&
        liveEntry &&
        liveEntry.socketId === candidate.socketId &&
        !getActiveGameByUserId(candidate.userId)
      ) {
        opponent = candidate;
        break;
      }
    }

    if (opponent) {
      createGameRoom(
        { userId: user.id, username: user.username, socketId: socket.id },
        opponent
      );
      return;
    }

    matchmakingQueue.push({
      userId: user.id,
      username: user.username,
      socketId: socket.id
    });
    socket.emit('matchWaiting', { message: 'Searching for an opponent...' });
  });

  socket.on('cancelMatch', () => {
    removeFromQueue(user.id);
    socket.emit('matchCancelled');
  });

  socket.on('sendInvite', ({ targetUserId } = {}) => {
    const targetId = Number(targetUserId);
    if (!Number.isInteger(targetId) || targetId <= 0 || targetId === user.id) {
      socket.emit('inviteError', { message: 'Invalid player selected.' });
      return;
    }

    if (getActiveGameByUserId(user.id)) {
      socket.emit('inviteError', { message: 'Finish your current match before inviting a friend.' });
      return;
    }

    const targetOnline = onlineUsers.get(targetId);
    if (!targetOnline) {
      socket.emit('inviteError', { message: 'That player is currently offline.' });
      return;
    }

    if (getActiveGameByUserId(targetId)) {
      socket.emit('inviteError', { message: `${targetOnline.username} is already in a match.` });
      return;
    }

    pendingInvites.set(`${user.id}->${targetId}`, {
      fromUserId: user.id,
      fromUsername: user.username,
      targetUserId: targetId
    });

    io.to(targetOnline.socketId).emit('receiveInvite', {
      fromUserId: user.id,
      fromUsername: user.username
    });

    socket.emit('inviteSent', {
      targetUserId: targetId,
      targetUsername: targetOnline.username
    });
  });

  socket.on('respondInvite', ({ fromUserId, accepted } = {}) => {
    const senderId = Number(fromUserId);
    const key = `${senderId}->${user.id}`;
    const invite = pendingInvites.get(key);
    pendingInvites.delete(key);

    if (!invite) {
      socket.emit('inviteError', { message: 'This game invite is no longer active.' });
      return;
    }

    const senderOnline = onlineUsers.get(senderId);

    if (!accepted) {
      if (senderOnline) {
        io.to(senderOnline.socketId).emit('inviteDeclined', {
          fromUserId: user.id,
          fromUsername: user.username
        });
      }
      return;
    }

    if (!senderOnline) {
      socket.emit('inviteError', { message: `${invite.fromUsername} went offline.` });
      return;
    }

    if (getActiveGameByUserId(senderId)) {
      socket.emit('inviteError', { message: `${invite.fromUsername} is already in another match.` });
      return;
    }

    if (getActiveGameByUserId(user.id)) {
      socket.emit('inviteError', { message: 'You are already in an active match.' });
      return;
    }

    removeFromQueue(senderId);
    removeFromQueue(user.id);

    createGameRoom(
      { userId: senderId, username: senderOnline.username, socketId: senderOnline.socketId },
      { userId: user.id, username: user.username, socketId: socket.id }
    );
  });

  socket.on('makeMove', ({ roomId, from, to, promotion } = {}) => {
    const game = activeGames.get(roomId);
    if (!game) {
      socket.emit('invalidMove', { reason: 'Match not found or already ended.' });
      return;
    }

    const isWhite = game.white.userId === user.id;
    const isBlack = game.black.userId === user.id;
    if (!isWhite && !isBlack) {
      socket.emit('invalidMove', { reason: 'You are not a participant in this match.' });
      return;
    }

    const expectedTurn = game.chess.turn();
    if ((expectedTurn === 'w' && !isWhite) || (expectedTurn === 'b' && !isBlack)) {
      socket.emit('invalidMove', { reason: 'It is not your turn.' });
      return;
    }

    let move;
    try {
      move = game.chess.move({
        from,
        to,
        promotion: promotion || 'q'
      });
    } catch (err) {
      socket.emit('invalidMove', { reason: 'Illegal move.' });
      return;
    }

    const gameStatus = getGameStatus(game.chess);

    io.to(roomId).emit('moveMade', {
      from: move.from,
      to: move.to,
      san: move.san,
      fen: game.chess.fen(),
      turn: game.chess.turn(),
      history: game.chess.history(),
      pgn: game.chess.pgn(),
      status: gameStatus.status,
      reason: gameStatus.reason,
      isGameOver: gameStatus.isGameOver,
      winner: gameStatus.winner
    });

    if (gameStatus.isGameOver) {
      cleanupGameRoom(game);
    }
  });

  socket.on('resign', ({ roomId } = {}) => {
    const game = roomId ? activeGames.get(roomId) : getActiveGameByUserId(user.id);
    if (!game) return;

    const isWhite = game.white.userId === user.id;
    const isBlack = game.black.userId === user.id;
    if (!isWhite && !isBlack) return;

    const winnerColor = isWhite ? 'b' : 'w';
    const winnerUser = isWhite ? game.black : game.white;

    io.to(game.roomId).emit('gameOver', {
      reason: 'resignation',
      winner: winnerColor,
      winnerUsername: winnerUser.username,
      loserUsername: user.username,
      message: `${user.username} resigned. ${winnerUser.username} wins!`
    });

    cleanupGameRoom(game);
  });

  socket.on('disconnect', () => {
    removeFromQueue(user.id);
    cleanupInvitesForUser(user.id);

    const currentEntry = onlineUsers.get(user.id);
    if (currentEntry && currentEntry.socketId === socket.id) {
      onlineUsers.delete(user.id);
      broadcastFriendStatus(user.id, false);
    }

    const game = getActiveGameByUserId(user.id);
    if (
      game &&
      (game.white.socketId === socket.id || game.black.socketId === socket.id)
    ) {
      const isWhite = game.white.socketId === socket.id;
      const winnerColor = isWhite ? 'b' : 'w';
      const opponent = isWhite ? game.black : game.white;

      io.to(game.roomId).emit('gameOver', {
        reason: 'disconnect',
        winner: winnerColor,
        winnerUsername: opponent.username,
        loserUsername: user.username,
        message: `${user.username} disconnected. ${opponent.username} wins!`
      });

      cleanupGameRoom(game);
    }
  });
});

initDb()
  .then(() => {
    server.listen(PORT, () => {
      console.log(`Server listening on http://localhost:${PORT}`);
    });
  })
  .catch((err) => {
    console.error('Failed to initialize SQLite database:', err);
    process.exit(1);
  });
