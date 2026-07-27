const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');

const app = express();
const server = http.createServer(app);

// 静态文件服务（提供 repeater.html 等页面）
app.use(express.static('public'));

// ========== WebSocket 中继 ==========
const wss = new WebSocket.Server({ server });
const clients = new Set();

// 中继状态（仅用于接收指示）
let receiving = false;

wss.on('connection', (ws) => {
  console.log('新客户端连接，当前连接数:', clients.size + 1);
  clients.add(ws);

  // 发送当前状态
  ws.send(JSON.stringify({ type: 'status', data: { isReceiving: receiving } }));

  ws.on('message', (message, isBinary) => {
    // 处理音频数据：转发给其他所有客户端
    if (isBinary) {
      // 如果目前不是接收状态，则广播接收开始
      if (!receiving) {
        receiving = true;
        broadcastStatus(true);
      }
      // 转发音频
      clients.forEach(client => {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(message, { binary: true });
        }
      });
      return;
    }

    // 处理文本消息（控制命令）
    try {
      const data = JSON.parse(message);
      if (data.type === 'ptt_request') {
        // 根据 action 更新状态
        const isStart = (data.action === 'start');
        if (isStart !== receiving) {
          receiving = isStart;
          broadcastStatus(receiving);
        }
      } else if (data.type === 'register') {
        // 可忽略注册消息
        console.log('客户端注册:', data.client);
      }
    } catch (e) {
      console.warn('非JSON文本:', message);
    }
  });

  ws.on('close', () => {
    clients.delete(ws);
    console.log('客户端断开，剩余连接数:', clients.size);
    if (clients.size === 0 && receiving) {
      receiving = false;
    }
  });
});

// 广播接收状态给所有客户端
function broadcastStatus(status) {
  const msg = JSON.stringify({ type: 'receiving', status });
  clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg);
    }
  });
}

// ========== 启动服务 ==========
const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`对讲服务器运行在 http://localhost:${PORT}`);
  console.log(`WebSocket 地址: ws://localhost:${PORT}/ws`);
});
