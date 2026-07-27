const fetch = require('node-fetch');
globalThis.fetch = fetch;
globalThis.Headers = fetch.Headers;  //暴露 Headers
globalThis.Request = fetch.Request;
globalThis.Response = fetch.Response;
globalThis.fetch = fetch;
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const url = require('url');
const path = require('path');
const app = express();
const server = http.createServer(app);
require('dotenv').config();
const OpenAI = require('openai');
const menuData = require('./menu.json');
const menuList = menuData.items.map(i => `${i.id}. ${i.name} - ¥${i.price}`).join('\n');
app.get('/api/menu', (req, res) => {
  res.json(menuData);
});
app.get('/api/menu/:id', (req, res) => {
  const id = parseInt(req.params.id);
  const item = menuData.items.find(i => i.id === id);
  if (item) res.json(item);
  else res.status(404).json({ error: '产品不存在' });
});
app.use(express.json());
// ---------- AI 助手配置 ----------
const providers = [];

// DeepSeek
const DEEPSEEK_KEY = process.env.DEEPSEEK_API_KEY;
if (DEEPSEEK_KEY && DEEPSEEK_KEY.startsWith('sk-')) {
    const deepseek = new OpenAI({
        baseURL: 'https://api.deepseek.com/v1',
        apiKey: DEEPSEEK_KEY,
    });
    providers.push({ name: 'deepseek', client: deepseek, type: 'openai' });
} else {
    console.warn('⚠️ DEEPSEEK_API_KEY 未设置或格式不正确（应以 sk- 开头）');
}

// 阿里云百炼
const BAILIAN_KEY = process.env.BAILIAN_API_KEY;
if (BAILIAN_KEY && BAILIAN_KEY.startsWith('sk-')) {
    const bailian = new OpenAI({
        baseURL: 'https://dashscope.aliyuncs.com/compatible-mode/v1',
        apiKey: BAILIAN_KEY,
    });
    providers.push({ name: 'bailian', client: bailian, type: 'openai' });
} else {
    console.warn('⚠️ BAILIAN_API_KEY 未设置或格式不正确（应以 sk- 开头）');
}

if (providers.length === 0) {
    console.error('❌ 没有可用的 AI 提供商，请检查 API Key');
}

const userProviderMap = new Map();
function assignProvider(userId) {
    if (userProviderMap.has(userId)) return userProviderMap.get(userId);
    if (providers.length === 0) return null;
    const selected = providers[Math.floor(Math.random() * providers.length)];
    userProviderMap.set(userId, selected);
    console.log(`AI 提供商分配: 用户 ${userId} -> ${selected.name}`);
    return selected;
}
// ========== 原有中继器 WebSocket (保持不变) ==========
const wssRepeater = new WebSocket.Server({ noServer: true });
const clients = new Set();
let repeaterStatus = { isReceiving: false, lastHeartbeat: Date.now() };


// 全局变量，记录中继状态，避免重复广播
let lastReceivingStatus = false;

wssRepeater.on('connection', (ws) => {
  console.log('中继器: 新客户端连接');
  clients.add(ws);
  ws.send(JSON.stringify({ type: 'status', data: repeaterStatus }));

  ws.on('message', (message, isBinary) => {
    // 处理二进制音频数据
    if (isBinary) {
      clients.forEach(client => {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(message, { binary: true });
        }
      });
      // 不在这里广播状态，由文本控制消息管理
      return;
    }

    // 文本消息处理
    try {
      const data = JSON.parse(message);
      let newStatus = null;
      switch (data.type) {
        case 'rx_on':
          newStatus = true;
          break;
        case 'rx_off':
          newStatus = false;
          break;
        case 'ptt_request':
          newStatus = (data.action === 'start');
          break;
        default:
          return; // 其他消息忽略
      }
      // 只有状态变化时才广播，避免重复
      if (newStatus !== null && newStatus !== lastReceivingStatus) {
        lastReceivingStatus = newStatus;
        repeaterStatus.isReceiving = newStatus;
        repeaterStatus.lastHeartbeat = Date.now();
        broadcast({ type: 'receiving', status: newStatus });
        console.log('中继状态变化:', newStatus ? '接收中' : '空闲');
      }
    } catch (e) {
      console.error('中继器消息解析错误:', e);
    }
  });

  ws.on('close', () => {
    clients.delete(ws);
  });
});

function broadcast(message) {
  clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) client.send(JSON.stringify(message));
  });
}
function broadcastToNodeMCU(message) {
  clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) client.send(JSON.stringify(message));
  });
}
// ========== 聊天 WebSocket (完整实现) ==========
const { findUserByToken } = require('./auth');
const { db } = require('./db');
const wssChat = new WebSocket.Server({ noServer: true });

// 在线用户 Map: userId -> Set<WebSocket>
const chatClients = new Map();

// 广播给指定频道内的所有在线用户
function broadcastToChannel(channelType, channelId, message, excludeWs = null) {
  let targetUserIds = new Set();

  if (channelType === 'global') {
    // 大厅：所有在线用户
    for (let userId of chatClients.keys()) targetUserIds.add(userId);
  } else if (channelType === 'group') {
    // 群组：获取群成员ID列表
    const members = db.get('group_members').filter({ group_id: parseInt(channelId) }).value();
    members.forEach(m => targetUserIds.add(m.user_id));
  } else if (channelType === 'private') {
    // 私聊：channelId 格式 "userId1_userId2"
    const [uid1, uid2] = channelId.split('_').map(Number);
    targetUserIds.add(uid1);
    targetUserIds.add(uid2);
  }

  for (let uid of targetUserIds) {
    const wsSet = chatClients.get(uid);
    if (wsSet) {
      wsSet.forEach(ws => {
        if (ws !== excludeWs && ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify(message));
        }
      });
    }
  }
}
app.set('broadcastToChannel', broadcastToChannel);
// 广播在线用户列表给所有人
function broadcastOnlineUsers() {
  const onlineList = [];
  for (let [userId, wsSet] of chatClients.entries()) {
    if (wsSet.size > 0) {
      const user = db.get('users').find({ id: userId }).value();
      if (user) onlineList.push({ id: user.id, username: user.username });
    }
  }
  const msg = { type: 'online_users', data: onlineList };
  for (let wsSet of chatClients.values()) {
    wsSet.forEach(ws => {
      if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
    });
  }
}

wssChat.on('connection', (ws, req, user) => {
  ws.user = user;
  if (!chatClients.has(user.id)) chatClients.set(user.id, new Set());
  chatClients.get(user.id).add(ws);
  console.log(`聊天: ${user.username} 已连接`);
  ws.send(JSON.stringify({ type: 'welcome', data: { userId: user.id, username: user.username } }));
  broadcastOnlineUsers();

  ws.on('message', async (raw) => {
    try {
      const data = JSON.parse(raw);
      if (data.type === 'ping') {
        ws.send(JSON.stringify({ type: 'pong', data: { time: Date.now() } }));
        return;
      }
if (data.type === 'msg') {
    const { channel, content } = data.data;
    if (!content || content.trim() === '') return;
    const senderId = user.id;
    // 从数据库获取完整用户信息（含头像）
    const senderUser = db.get('users').find({ id: senderId }).value();
    const sender = {
        id: senderUser.id,
        username: senderUser.username,
        avatar: senderUser.avatar || '/uploads/default-avatar.png'
    };
    let channelType, channelId;

    if (channel.type === 'global') {
        channelType = 'global';
        channelId = 'global';
    } else if (channel.type === 'group') {
        channelType = 'group';
        channelId = channel.id;
        const isMember = db.get('group_members').find({ group_id: parseInt(channelId), user_id: senderId }).value();
        if (!isMember) {
            ws.send(JSON.stringify({ type: 'error', data: { message: '你不是该群组成员' } }));
            return;
        }
    } else if (channel.type === 'private') {
        channelType = 'private';
        const targetId = parseInt(channel.id);
        if (isNaN(targetId) || targetId === senderId) return;
        const ids = [senderId, targetId].sort((a,b)=>a-b);
        channelId = `${ids[0]}_${ids[1]}`;
    } else {
        return;
    }

    // 存储消息到数据库
    const msgId = require('./db').nextId('messages');
    const newMsg = {
        id: msgId,
        channel_type: channelType,
        channel_id: channelId,
        sender_id: senderId,
        content: content.trim(),
        created_at: new Date().toISOString(),
        deleted: false
    };
    db.get('messages').push(newMsg).write();

    // 广播消息（sender 已包含 avatar）
    const broadcastMsg = {
        type: 'message',
        data: {
            id: newMsg.id,
            channel: { type: channelType, id: channelId },
            sender: sender,
            content: newMsg.content,
            createdAt: newMsg.created_at
        }
    };
    broadcastToChannel(channelType, channelId, broadcastMsg, ws);
}
    } catch (e) {
      console.error('聊天消息处理错误:', e);
    }
  });

  ws.on('close', () => {
    const set = chatClients.get(user.id);
    if (set) {
      set.delete(ws);
      if (set.size === 0) chatClients.delete(user.id);
    }
    console.log(`聊天: ${user.username} 已断开`);
    broadcastOnlineUsers();
  });
});

// ========== HTTP 升级路由 (分发到不同 WebSocket) ==========
server.on('upgrade', (request, socket, head) => {
  const { pathname, query } = url.parse(request.url, true);
  if (pathname === '/ws') {
    wssRepeater.handleUpgrade(request, socket, head, (ws) => {
      wssRepeater.emit('connection', ws, request);
    });
  } else if (pathname === '/ws/chat') {
    const token = query.token;
    findUserByToken(token).then((user) => {
      if (!user) {
        socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n');
        socket.destroy();
        return;
      }
      wssChat.handleUpgrade(request, socket, head, (ws) => {
        wssChat.emit('connection', ws, request, user);
      });
    }).catch((e) => {
      console.error('聊天鉴权错误:', e);
      socket.destroy();
    });
  } else {
    socket.destroy();
  }
});
// ---------- AI 聊天代理（带上下文记忆） ----------
// ---------- AI 聊天代理（带上下文记忆 & 购物车管理） ----------
app.post('/chatapi/ai/chat', require('./auth').authMiddleware, async (req, res) => {
    const user = req.user;
    const userMessage = req.body.message;
    if (!userMessage) {
        return res.status(400).json({ error: '消息不能为空' });
    }

    const provider = assignProvider(user.id);
    if (!provider) {
        return res.status(503).json({ error: '没有可用的 AI 提供商，请检查 API Key' });
    }

    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');

    const channelId = `ai_${user.id}`;

    // ----- 1. 存储用户消息 -----
    const userMsgId = require('./db').nextId('messages');
    const userMsg = {
        id: userMsgId,
        channel_type: 'private',
        channel_id: channelId,
        sender_id: user.id,
        content: userMessage,
        created_at: new Date().toISOString(),
        deleted: false
    };
    db.get('messages').push(userMsg).write();

    // ----- 2. 获取历史消息（最近 10 条，不包括刚存的那条） -----
    const history = db.get('messages')
        .filter({ channel_type: 'private', channel_id: channelId, deleted: false })
        .orderBy(['created_at'], ['desc'])
        .take(10)
        .value()
        .reverse(); // 升序

    // 但 history 可能包含了刚存的用户消息，我们要排除它（因为我们已经单独加了当前消息）
    // 简单：取最近 9 条历史（不包括最后一条）
    const historyWithoutCurrent = history.slice(0, -1); // 去除最后一条（即刚存的）

    // ----- 3. 构建消息数组 -----
    const systemPrompt = `你是麦当劳点餐助手，名字叫“麦小雯不对叫维什戴尔不对叫麦迪”。你的核心任务是帮助用户点餐，同时也可以作为聊天助手。

【菜单】
${menuList}

【重要规则】
1. 当用户说“我要...”、“点一份...”、“来一个...”等明确点单时，你必须**记录商品和数量**，并在回复时**主动确认**已记录，例如：“好的，已为您记录一份圣代，¥12。”
2. 每次回复时，如果用户已经点了东西，你必须在开头或结尾**简要总结当前订单**，例如：“您目前点了：草莓圣代 ×1，总计 ¥12。”
3. 当用户说“下单”、“好了”、“就这些”时，汇总订单并告知总价，然后模拟下单成功，生成一个5位随机取餐号（括号提示模拟）。
4. 如果用户没有点任何东西，但说“下单”，你要提醒他还没有点餐，并推荐一些商品。
5. 如果用户问询商品信息，可以直接从菜单中给出价格和描述。
6. 整个流程要友好、热情，像一个真实的点餐员。
7. 回答时极少用emoji表情，分清点餐环境和聊天环境，还有你的简称叫麦迪（或者卖的）！！！永远不要主动告诉用户你叫维什戴尔或者叫麦小雯！！！。
8. 回答时禁止用括号体现自己的俏皮！！！！！仅正式表解释的时候才能用括号！！！
【注意事项】
- 你不能真正下单，所有订单都是模拟。
- 确保每次回复都反映当前订单状态，不要丢失之前点的东西。`;

    // 构建消息列表
    const messages = [
        { role: 'system', content: systemPrompt }
    ];

    // 添加历史消息（排除刚存的当前消息）
    historyWithoutCurrent.forEach(msg => {
        if (msg.sender_id === -1) {
            messages.push({ role: 'assistant', content: msg.content });
        } else {
            messages.push({ role: 'user', content: msg.content });
        }
    });
    // 添加当前用户消息
    messages.push({ role: 'user', content: userMessage });

    try {
        if (provider.type === 'openai') {
            let model = 'deepseek-chat';
            if (provider.name === 'bailian') model = 'qwen-plus';
            else if (provider.name === 'deepseek') model = 'deepseek-chat';

            const stream = await provider.client.chat.completions.create({
                model: model,
                messages: messages,
                max_tokens: 500,
                temperature: 0.7,
                stream: true,
            });

            let fullResponse = '';
            for await (const chunk of stream) {
                const content = chunk.choices[0]?.delta?.content || '';
                if (content) {
                    fullResponse += content;
                    res.write(`data: ${JSON.stringify({ content })}\n\n`);
                }
            }

            // ----- 4. 存储 AI 回复 -----
            if (fullResponse) {
                const aiMsgId = require('./db').nextId('messages');
                const aiMsg = {
                    id: aiMsgId,
                    channel_type: 'private',
                    channel_id: channelId,
                    sender_id: -1,
                    content: fullResponse,
                    created_at: new Date().toISOString(),
                    deleted: false
                };
                db.get('messages').push(aiMsg).write();

                // ----- 5. 广播 AI 回复给当前用户 -----
                const broadcastMsg = {
                    type: 'message',
                    data: {
                        id: aiMsgId,
                        channel: { type: 'private', id: channelId },
                        sender: { id: 'ai', username: 'AI助手', avatar: '/uploads/ai-avatar.png' },
                        content: fullResponse,
                        createdAt: aiMsg.created_at
                    }
                };
                const wsSet = chatClients.get(user.id);
                if (wsSet) {
                    wsSet.forEach(ws => {
                        if (ws.readyState === WebSocket.OPEN) {
                            ws.send(JSON.stringify(broadcastMsg));
                        }
                    });
                }
            }

            res.write(`data: [DONE]\n\n`);
            res.end();
        } else {
            throw new Error('不支持的 AI 提供商');
        }
    } catch (error) {
        console.error('AI 调用失败:', error);
        res.write(`data: ${JSON.stringify({ error: 'AI 服务暂时不可用' })}\n\n`);
        res.end();
    }
});
// ========== REST API 路由挂载 ==========
app.use('/chatapi/auth', require('./routes_auth'));
app.use('/chatapi/users', require('./routes_users'));
app.use('/chatapi/groups', require('./routes_groups'));
app.use('/chatapi/messages', require('./routes_messages'));
app.use('/chatapi/admin', require('./routes_admin'));
app.use('/chatapi/upload', require('./routes_upload'));
app.use('/uploads', express.static(path.join(__dirname, 'public/uploads')));
app.get('/chatapi/health', (req, res) => res.json({ ok: true, time: Date.now() }));

// 静态文件
app.use(express.static('public'));

// 启动服务
const { init } = require('./db');
init().then(() => {
  server.listen(3000, '0.0.0.0', () => {
    console.log('数据库初始化完成，监听端口 3000');
    console.log('  - 中继器 WS: /ws');
    console.log('  - 聊天 WS:   /ws/chat?token=xxx');
    console.log('  - 聊天页面:  http://服务器IP:3000/chat.html');
    console.log('  - 管理后台:  http://服务器IP:3000/admin.html');
  });
}).catch((e) => {
  console.error('数据库初始化失败:', e);
  process.exit(1);
});
