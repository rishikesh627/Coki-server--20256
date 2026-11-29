// save as server.js
// npm install express ws fca-mafiya

const fs = require('fs');
const express = require('express');
const wiegine = require('fca-mafiya');
const WebSocket = require('ws');

const app = express();
const PORT = process.env.PORT || 22133;

/* ================= GLOBAL STATE ================= */

const tasks = new Map(); // Map<letterId, task>
let startTime = Date.now();

const monitorData = {
  activeTasks: 0,
  totalSent: 0
};

/* ================= LETTER ID (A-Z reuse free letter) ================= */

const LETTERS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'.split('');

function generateLetterTaskId() {
  for (const letter of LETTERS) {
    if (!tasks.has(letter)) return letter;
  }
  return 'Z' + (tasks.size + 1); // fallback if 26+ running
}

/* ================= HELPERS ================= */

function rand(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

function broadcast(msg) {
  if (!wss) return;
  const payload = JSON.stringify(msg);
  wss.clients.forEach(c => {
    if (c.readyState === WebSocket.OPEN) {
      try { c.send(payload); } catch (e) {}
    }
  });
}

function broadcastTaskList() {
  const list = [];
  for (const [id, t] of tasks.entries()) {
    list.push({
      taskId: id,
      threadID: t.data.threadID,
      delay: t.config.delay,
      totalMessages: t.data.messages.length,
      sent: t.data.currentIndex,
      loop: t.data.loopCount,
      healthy: t.config.running ? 'running' : 'stopped'
    });
  }
  list.sort((a, b) => a.taskId.localeCompare(b.taskId));
  broadcast({ type: 'task_list', tasks: list });
}

// refresh every 2s
setInterval(broadcastTaskList, 2000);

/* ================= TASK START ================= */

function startTask(data) {
  const cookiesRaw = (data.cookieContent || '').trim();
  const messagesRaw = (data.messageContent || '').trim();

  if (!cookiesRaw) {
    broadcast({ type: 'log', message: '❌ No cookie provided' });
    return;
  }
  if (!messagesRaw) {
    broadcast({ type: 'log', message: '❌ No messages provided' });
    return;
  }
  if (!/^\d+$/.test(String(data.threadID || '').trim())) {
    broadcast({ type: 'log', message: '❌ Invalid thread ID' });
    return;
  }

  // Parse cookies — support both newline-separated raw or JSON file
  let cookies = [];
  try {
    const parsed = JSON.parse(cookiesRaw);
    if (Array.isArray(parsed)) cookies = parsed.filter(Boolean);
    else if (typeof parsed === 'object') cookies = [parsed];
  } catch {
    cookies = cookiesRaw.split('\n').map(l => l.trim()).filter(Boolean);
  }
  if (cookies.length === 0) {
    broadcast({ type: 'log', message: '❌ No valid cookies found' });
    return;
  }

  const messages = messagesRaw.split('\n').map(l => l.trim()).filter(Boolean);
  if (messages.length === 0) {
    broadcast({ type: 'log', message: '❌ No valid messages found' });
    return;
  }

  const taskId = generateLetterTaskId();

  const task = {
    taskId,
    config: {
      delay: parseInt(data.delay) || 5,
      prefix: data.prefix || '',
      running: true,
      cookies
    },
    data: {
      threadID: String(data.threadID).trim(),
      messages,
      currentIndex: 0,
      loopCount: 0
    },
    sessions: [], // healthy apis
    sessionBusy: false,
    timer: null
  };

  tasks.set(taskId, task);
  monitorData.activeTasks = tasks.size;

  broadcast({ type: 'log', message: `🚀 Task [${taskId}] starting...` });
  broadcastTaskList();

  loginAllSessions(task);
}

/* ================= LOGIN ALL COOKIES FOR A TASK ================= */

function loginAllSessions(task) {
  const { taskId, config } = task;
  let done = 0;
  const total = config.cookies.length;

  config.cookies.forEach((cookie, idx) => {
    wiegine.login(cookie, { logLevel: 'silent', forceLogin: true }, (err, api) => {
      done++;
      if (err || !api) {
        broadcast({ type: 'log', message: `[Task ${taskId}] ❌ Cookie #${idx + 1} login failed` });
      } else {
        api.getThreadInfo(task.data.threadID, (e) => {
          if (e) {
            broadcast({ type: 'log', message: `[Task ${taskId}] ⚠️ Cookie #${idx + 1} no thread access` });
          } else {
            // attach id so we can rotate
            task.sessions.push(api);
            broadcast({ type: 'log', message: `[Task ${taskId}] ✅ Cookie #${idx + 1} ready (${task.sessions.length} total)` });
          }
          if (done === total) finishLogin(task);
        });
        return;
      }
      if (done === total) finishLogin(task);
    });
  });

  // safety: if cookies list is empty for some reason
  if (total === 0) finishLogin(task);
}

function finishLogin(task) {
  const t = tasks.get(task.taskId);
  if (!t) return;
  if (!t.config.running) return;

  if (t.sessions.length === 0) {
    broadcast({ type: 'log', message: `🛑 Task [${t.taskId}] no healthy cookies — stopping` });
    stopTask(t.taskId, 'No healthy cookies');
    return;
  }

  broadcast({ type: 'log', message: `▶️ Task [${t.taskId}] running with ${t.sessions.length} session(s)` });

  // begin sending loop
  t.timer = setTimeout(() => sendNext(t.taskId), 500);
}

/* ================= SEND LOOP ================= */

function sendNext(taskId) {
  const t = tasks.get(taskId);
  if (!t || !t.config.running) return;

  if (t.data.currentIndex >= t.data.messages.length) {
    t.data.currentIndex = 0;
    t.data.loopCount++;
    broadcast({ type: 'log', message: `[Task ${taskId}] 🔁 Loop #${t.data.loopCount}` });
  }

  const raw = t.data.messages[t.data.currentIndex];
  const msg = t.config.prefix ? `${t.config.prefix} ${raw}` : raw;

  // rotate sessions
  const api = t.sessions[t.data.currentIndex % t.sessions.length];

  api.sendMessage(msg, t.data.threadID, (err) => {
    const t2 = tasks.get(taskId);
    if (!t2) return;

    if (err) {
      broadcast({ type: 'log', message: `[Task ${taskId}] ❌ Send failed: ${err.message || err}` });
    } else {
      broadcast({ type: 'log', message: `[Task ${taskId}] ✅ Sent ${t2.data.currentIndex + 1}/${t2.data.messages.length}` });
      t2.data.currentIndex++;
      monitorData.totalSent++;
    }

    if (t2.config.running) {
      t2.timer = setTimeout(() => sendNext(taskId), t2.config.delay * 1000);
    }
  });
}

/* ================= STOP ================= */

function stopTask(taskId, reason = 'Stopped by user') {
  const t = tasks.get(taskId);
  if (!t) {
    broadcast({ type: 'log', message: `❌ Task [${taskId}] not found` });
    return;
  }

  t.config.running = false;
  if (t.timer) clearTimeout(t.timer);

  // logout sessions
  t.sessions.forEach(api => {
    try { if (typeof api.logout === 'function') api.logout(); } catch (e) {}
  });
  t.sessions = [];

  tasks.delete(taskId); // 🔓 letter free
  monitorData.activeTasks = tasks.size;

  broadcast({ type: 'log', message: `⏹ Task [${taskId}] stopped: ${reason}` });
  broadcastTaskList();
}

/* ================= HTML CONTROL PANEL ================= */

const htmlControlPanel = `
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>PAGAL DON HERE COOKIE CONVO SERVER</title>
<style>
  *{box-sizing:border-box;font-family:Inter,system-ui,Arial,sans-serif}
  html,body{height:100%;margin:0;background:#000;color:#cfcfcf}
  body{
    background: linear-gradient(180deg, #020202 0%, #07070a 30%, #0b1220 100%);
    overflow-y:auto;
  }
  .matrix {
    position:fixed; top:0; left:0; width:100%; height:220px;
    pointer-events:none; mix-blend-mode:screen; opacity:0.12;
    background-image:
      radial-gradient(circle at 10% 20%, rgba(0,255,150,0.06) 0 1px, transparent 2px),
      radial-gradient(circle at 40% 60%, rgba(0,255,255,0.05) 0 1px, transparent 2px),
      radial-gradient(circle at 80% 30%, rgba(0,120,255,0.04) 0 1px, transparent 2px);
    animation: floaty 6s linear infinite;
  }
  @keyframes floaty {
    0%{transform:translateY(0) rotate(0)}
    50%{transform:translateY(6px) rotate(0.5deg)}
    100%{transform:translateY(0) rotate(0)}
  }
  header{
    padding:18px 22px;
    display:flex; align-items:center; gap:16px;
    border-bottom:1px solid rgba(255,255,255,0.03);
    background:linear-gradient(90deg, rgba(0,0,0,0.6), rgba(10,10,20,0.3));
    backdrop-filter: blur(4px);
  }
  header h1{margin:0;font-size:18px;color:#39ff14; text-shadow:0 0 8px rgba(57,255,20,0.06)}
  header .sub{font-size:12px;color:#8f8f8f;margin-left:auto}

  .container{max-width:1000px;margin:20px auto;padding:20px}
  .panel{
    background: rgba(15,15,15,0.6);
    border: 1px solid rgba(255,255,255,0.03);
    padding:16px;border-radius:10px;margin-bottom:16px;
    box-shadow: 0 8px 30px rgba(0,0,0,0.7);
  }

  label{font-size:13px;color:#9ad8ff}
  .row{display:grid;grid-template-columns:1fr 1fr;gap:12px}
  .full{grid-column:1/3}
  input[type="text"], input[type="number"], textarea, .fake-file {
    width:100%; padding:10px;border-radius:8px;border:1px solid rgba(60,120,200,0.12);
    background: rgba(6,20,40,0.6); color:#dfefff; outline:none;
    transition: box-shadow .18s ease, transform .06s ease, background .12s;
  }
  .fake-file{display:flex;align-items:center;gap:8px;cursor:pointer}
  input[type=file]{display:block}
  .controls{display:flex;gap:10px;flex-wrap:wrap;margin-top:12px}

  button{
    padding:10px 14px;border-radius:8px;border:0;cursor:pointer;
    background:#0b7dda;color:white;font-weight:600;
    box-shadow:0 6px 18px rgba(11,125,218,0.12);
  }
  button:disabled{opacity:.5;cursor:not-allowed}
  button.danger{background:#c22;}

  .log{height:300px;overflow:auto;background:#020202;border-radius:8px;padding:12px;font-family:monospace;color:#39ff14;border:1px solid rgba(57,255,20,0.06)}
  small{color:#7f9ab3}

  .blue-input{background:linear-gradient(180deg,#021428,#00131f); border:1px solid rgba(30,120,210,0.25)}

  .cookie-opts{display:flex;gap:12px;align-items:center;margin:8px 0}
  .cookie-opts label{color:#9ad8ff;font-size:13px}

  /* TASK PANEL */
  #taskPanel{
    position:fixed; top:80px; right:20px; width:250px;
    background: rgba(0,10,10,0.9); border:1px solid #0f0;
    padding:10px; border-radius:8px;
    max-height:70vh; overflow-y:auto; z-index:9999;
    box-shadow:0 0 15px rgba(0,255,0,0.25);
    font-family:monospace;
  }
  #taskPanel h3{margin:0 0 8px;color:#39ff14;font-size:13px;}
  .task-item{
    cursor:pointer;padding:7px;margin-bottom:6px;
    background:#111;border:1px solid #222;border-radius:6px;
    display:flex;justify-content:space-between;align-items:center;
    transition:0.15s;
  }
  .task-item:hover{background:#1b1b1b;border-color:#f44;box-shadow:0 0 8px rgba(255,80,80,0.4)}
  .task-id{color:#0ff;font-weight:bold;font-size:14px;}
  .task-meta{color:#888;font-size:11px;}

  @media (max-width:720px){
    .row{grid-template-columns:1fr}.full{grid-column:auto}
    #taskPanel{position:static;width:auto;margin:0 20px 20px;}
  }
</style>
</head>
<body>
  <div class="matrix" aria-hidden="true"></div>
  <header>
    <h1>PAGAL DON HERE  COOKIE CONVO SERVER</h1>
    <div class="sub">Status panel • Multi-task A–Z • Click task to stop</div>
  </header>

  <!-- TASK PANEL -->
  <div id="taskPanel">
    <h3>ACTIVE TASKS (A–Z)</h3>
    <div id="taskList"><div style="color:#666;">No active tasks</div></div>
  </div>

  <div class="container">
    <div class="panel">
      <div style="display:flex;gap:12px;align-items:center;flex-wrap:wrap">
        <div>
          <div>
            <strong style="color:#9ad8ff">Cookie option:</strong>
            <div class="cookie-opts">
              <label><input type="radio" name="cookie-mode" value="file" checked> Upload file</label>
              <label><input type="radio" name="cookie-mode" value="paste"> Paste cookies</label>
            </div>
          </div>

          <div id="cookie-file-wrap">
            <label for="cookie-file">Upload cookie file (.txt or .json)</label><br>
            <input id="cookie-file" type="file" accept=".txt,.json">
            <small>Choose cookie file to upload</small>
          </div>

          <div id="cookie-paste-wrap" style="display:none;margin-top:10px">
            <label for="cookie-paste">Paste cookies here</label>
            <textarea id="cookie-paste" rows="6" placeholder="Paste cookies JSON or raw text"></textarea>
            <small>One cookie per line, or a JSON array</small>
          </div>
        </div>

        <div style="min-width:260px">
          <label for="thread-id">Thread/Group ID</label>
          <input id="thread-id" class="blue-input" type="text" placeholder="Enter thread/group ID">
          <small>Where messages will be sent</small>

          <div style="margin-top:8px">
            <label for="delay">Delay (seconds)</label>
            <input id="delay" class="blue-input" type="number" value="5" min="1">
            <small>Delay between messages</small>
          </div>
        </div>
      </div>

      <div class="row" style="margin-top:12px">
        <div>
          <label for="prefix">Message Prefix (optional)</label>
          <input id="prefix" class="blue-input" type="text" placeholder="Prefix before each message">
          <small>Optional</small>
        </div>

        <div>
          <label for="message-file">Messages File (.txt)</label>
          <input id="message-file" type="file" accept=".txt">
          <small>One message per line</small>
        </div>

        <div class="full" style="margin-top:12px">
          <div class="controls">
            <button id="start-btn">Start Sending</button>
            <div style="margin-left:auto;align-self:center;color:#9ad8ff" id="status">Status: Connecting...</div>
          </div>
        </div>
      </div>
    </div>

    <div class="panel">
      <h3 style="margin-top:0;color:#9ad8ff">Logs</h3>
      <div class="log" id="log-container"></div>
    </div>
  </div>

<script>
  const socketProtocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
  const socket = new WebSocket(socketProtocol + '//' + location.host + '/ws');

  const logContainer = document.getElementById('log-container');
  const statusDiv = document.getElementById('status');
  const startBtn = document.getElementById('start-btn');

  const cookieFileInput = document.getElementById('cookie-file');
  const cookiePaste = document.getElementById('cookie-paste');
  const threadIdInput = document.getElementById('thread-id');
  const delayInput = document.getElementById('delay');
  const prefixInput = document.getElementById('prefix');
  const messageFileInput = document.getElementById('message-file');

  const cookieFileWrap = document.getElementById('cookie-file-wrap');
  const cookiePasteWrap = document.getElementById('cookie-paste-wrap');

  const taskListEl = document.getElementById('taskList');

  function addLog(text){
    const d = new Date().toLocaleTimeString();
    const div = document.createElement('div');
    div.textContent = '['+d+'] ' + text;
    logContainer.appendChild(div);
    logContainer.scrollTop = logContainer.scrollHeight;
  }

  socket.onopen = () => {
    addLog('Connected to server websocket');
    statusDiv.textContent = 'Status: Connected';
    socket.send(JSON.stringify({ type: 'get_tasks' }));
  };
  socket.onmessage = (ev) => {
    let data;
    try { data = JSON.parse(ev.data); } catch { return; }

    if(data.type === 'log') addLog(data.message);

    if(data.type === 'status'){
      statusDiv.textContent = data.running ? 'Status: Sending' : 'Status: Connected';
    }

    if(data.type === 'task_list') renderTasks(data.tasks);

    if(data.type === 'task_started'){
      addLog('✅ Task [' + data.taskId + '] started');
    }
    if(data.type === 'stopped'){
      addLog('⏹ Task [' + data.taskId + '] stopped: ' + (data.reason || ''));
    }
  };
  socket.onclose = () => addLog('WebSocket disconnected');

  /* TASK LIST RENDER */
  function renderTasks(tasks){
    if(!tasks || tasks.length === 0){
      taskListEl.innerHTML = '<div style="color:#666;">No active tasks</div>';
      return;
    }
    tasks.sort((a,b)=>a.taskId.localeCompare(b.taskId));

    taskListEl.innerHTML = tasks.map(t => \`
      <div class="task-item" data-taskid="\${t.taskId}">
        <span class="task-id">[\${t.taskId}]</span>
        <span class="task-meta">\${t.sent}/\${t.totalMessages} • \${t.delay}s • L\${t.loop}</span>
      </div>
    \`).join('');

    taskListEl.querySelectorAll('.task-item').forEach(el => {
      el.onclick = () => {
        const id = el.dataset.taskid;
        if(!confirm('Stop task [' + id + ']?')) return;
        socket.send(JSON.stringify({ type: 'stop_by_id', taskId: id }));
      };
    });
  }

  /* COOKIE MODE TOGGLE */
  document.querySelectorAll('input[name="cookie-mode"]').forEach(r=>{
    r.addEventListener('change',(ev)=>{
      if(ev.target.value === 'file'){
        cookieFileWrap.style.display = 'block';
        cookiePasteWrap.style.display = 'none';
      }else{
        cookieFileWrap.style.display = 'none';
        cookiePasteWrap.style.display = 'block';
      }
    });
  });

  /* GLOW CYCLE */
  const glowColors = [
    '0 0 12px rgba(57,255,20,0.9), 0 0 30px rgba(57,255,20,0.08)',
    '0 0 12px rgba(0,200,255,0.9), 0 0 30px rgba(0,200,255,0.08)',
    '0 0 12px rgba(120,80,255,0.9), 0 0 30px rgba(120,80,255,0.08)',
    '0 0 12px rgba(255,80,80,0.9), 0 0 30px rgba(255,80,80,0.08)',
    '0 0 12px rgba(255,190,0,0.9), 0 0 30px rgba(255,190,0,0.08)',
    '0 0 12px rgba(0,255,150,0.9), 0 0 30px rgba(0,255,150,0.08)',
    '0 0 12px rgba(255,120,200,0.9), 0 0 30px rgba(255,120,200,0.08)',
    '0 0 12px rgba(100,255,255,0.9), 0 0 30px rgba(100,255,255,0.08)'
  ];
  const focusable = [cookieFileInput, cookiePaste, threadIdInput, delayInput, prefixInput, messageFileInput];
  focusable.forEach(elem=>{
    elem.dataset.colorIndex = '0';
    elem.addEventListener('focus', ()=>{
      let idx = parseInt(elem.dataset.colorIndex || '0');
      idx = (idx + 1) % glowColors.length;
      elem.style.boxShadow = glowColors[idx];
      elem.dataset.colorIndex = idx.toString();
      elem.style.transform = 'translateY(-1px)';
      setTimeout(()=>{ elem.style.transform = ''; }, 120);
    });
  });

  /* START TASK */
  startBtn.addEventListener('click', ()=>{
    const cookieMode = document.querySelector('input[name="cookie-mode"]:checked').value;
    if(cookieMode === 'file' && cookieFileInput.files.length === 0){
      addLog('Please choose cookie file or switch to paste option.'); return;
    }
    if(cookieMode === 'paste' && cookiePaste.value.trim().length === 0){
      addLog('Please paste cookies.'); return;
    }
    if(!threadIdInput.value.trim()){
      addLog('Please enter Thread/Group ID'); return;
    }
    if(messageFileInput.files.length === 0){
      addLog('Please choose messages file (.txt)'); return;
    }

    const startSend = (cookieContent, messageContent) => {
      socket.send(JSON.stringify({
        type: 'start',
        cookieContent,
        messageContent,
        threadID: threadIdInput.value.trim(),
        delay: parseInt(delayInput.value) || 5,
        prefix: prefixInput.value.trim()
      }));
    };

    const msgReader = new FileReader();
    msgReader.onload = (e) => {
      const messageContent = e.target.result;
      if(cookieMode === 'paste'){
        startSend(cookiePaste.value, messageContent);
      }else{
        const cookieReader = new FileReader();
        cookieReader.onload = (ev) => startSend(ev.target.result, messageContent);
        cookieReader.onerror = () => addLog('Failed to read cookie file');
        cookieReader.readAsText(cookieFileInput.files[0]);
      }
    };
    msgReader.readAsText(messageFileInput.files[0]);
  });

  addLog('Control panel ready');
</script>
</body>
</html>
`;

/* ================= EXPRESS + WS ================= */

app.get('/', (req, res) => {
  res.send(htmlControlPanel);
});

const server = app.listen(PORT, () => {
  console.log(`🚀 Control panel: http://localhost:${PORT}`);
});

let wss;
wss = new WebSocket.Server({ server, path: '/ws' });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.send(JSON.stringify({ type: 'status', running: tasks.size > 0 }));
  broadcastTaskList();

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw); } catch { return; }

    if (data.type === 'start') {
      startTask(data);
    } else if (data.type === 'stop_by_id') {
      const id = String(data.taskId || '').trim().toUpperCase();
      stopTask(id, 'Stopped by user');
    } else if (data.type === 'stop') {
      // stop ALL tasks
      for (const id of Array.from(tasks.keys())) stopTask(id, 'Stop all');
    } else if (data.type === 'get_tasks') {
      broadcastTaskList();
    }
  });
});

/* keepalive */
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

process.on('uncaughtException', err => {
  console.log('🛡 Error:', err.message);
});
process.on('unhandledRejection', err => {
  console.log('🛡 Rejection:', err?.message || err);
});