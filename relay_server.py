#!/usr/bin/env python3
"""
WorkBuddy Relay Server (Python, 零依赖)
部署到 Render 等平台，作为手机和电脑之间的公网中转。

功能：
1. HTTP：托管手机端页面、房间 API、健康检查
2. WebSocket：转发手机端和 Agent 之间的消息
3. 房间管理：创建/验证/清理

零依赖，纯 Python 标准库。
"""

import hashlib
import base64
import http.server
import json
import os
import secrets
import socket
import struct
import sys
import threading
import time
import re
import uuid
from urllib.parse import urlparse, parse_qs

PORT = int(os.environ.get('PORT', 7860))  # HuggingFace Spaces 默认用 7860

# ═══════════════════════════════════════════
#  房间管理
# ═══════════════════════════════════════════

rooms_lock = threading.Lock()
rooms = {}  # room_id -> { 'agent': WebSocketHandler|None, 'phones': set(), 'secret': str, 'created_at': float }


def create_room():
    """创建新房间，返回 (room_id, secret)"""
    room_id = uuid.uuid4().hex[:8]
    secret = uuid.uuid4().hex[:16]
    with rooms_lock:
        rooms[room_id] = {
            'agent': None,
            'phones': set(),
            'secret': secret,
            'created_at': time.time(),
            'last_activity': time.time(),
        }
    print(f"[Room] Created: {room_id}")
    return room_id, secret


def cleanup_rooms():
    """定期清理空闲超过 2 小时的房间"""
    while True:
        time.sleep(600)  # 每 10 分钟检查
        now = time.time()
        to_delete = []
        with rooms_lock:
            for rid, room in rooms.items():
                if room['agent'] is None and len(room['phones']) == 0:
                    if now - room['last_activity'] > 7200:  # 2 小时
                        to_delete.append(rid)
            for rid in to_delete:
                del rooms[rid]
                print(f"[Cleanup] Removed room: {rid}")


# 启动清理线程
threading.Thread(target=cleanup_rooms, daemon=True).start()


# ═══════════════════════════════════════════
#  WebSocket 帧处理
# ═══════════════════════════════════════════

def ws_encode_frame(data, opcode=0x1):
    """编码 WebSocket 帧（服务端不 mask）"""
    payload = data.encode('utf-8') if isinstance(data, str) else data
    frame = bytearray()
    frame.append(0x80 | opcode)
    length = len(payload)
    if length < 126:
        frame.append(length)
    elif length < 65536:
        frame.append(126)
        frame.extend(struct.pack('>H', length))
    else:
        frame.append(127)
        frame.extend(struct.pack('>Q', length))
    frame.extend(payload)
    return bytes(frame)


def ws_decode_frame(buf):
    """
    解码 WebSocket 帧。
    返回 (opcode, payload_bytes, consumed_bytes) 或 None。
    """
    if len(buf) < 2:
        return None
    b0, b1 = buf[0], buf[1]
    opcode = b0 & 0x0F
    masked = (b1 & 0x80) != 0
    length = b1 & 0x7F
    offset = 2
    if length == 126:
        if len(buf) < 4:
            return None
        length = struct.unpack('>H', buf[2:4])[0]
        offset = 4
    elif length == 127:
        if len(buf) < 10:
            return None
        length = struct.unpack('>Q', buf[2:10])[0]
        offset = 10
    if masked:
        if len(buf) < offset + 4:
            return None
        mask_key = buf[offset:offset + 4]
        offset += 4
    if len(buf) < offset + length:
        return None
    payload = bytearray(buf[offset:offset + length])
    if masked:
        for i in range(length):
            payload[i] ^= mask_key[i % 4]
    return (opcode, bytes(payload), offset + length)


# ═══════════════════════════════════════════
#  WebSocket 连接处理
# ═══════════════════════════════════════════

class WebSocketHandler:
    """处理单个 WebSocket 连接"""

    def __init__(self, conn, addr, role, room_id):
        self.conn = conn
        self.addr = addr
        self.role = role  # 'agent' or 'phone'
        self.room_id = room_id
        self.alive = True
        self._send_lock = threading.Lock()

    def run(self):
        """主循环：接收消息并转发"""
        room = rooms.get(self.room_id)
        if not room:
            return

        # 注册到房间
        with rooms_lock:
            if self.role == 'agent':
                old_agent = room['agent']
                if old_agent:
                    try:
                        old_agent.send_json({'type': 'error', 'message': 'Replaced by new agent'})
                        old_agent.close()
                    except Exception:
                        pass
                room['agent'] = self
                print(f"[Agent] Connected to room {self.room_id}")
                # 通知手机端
                self._broadcast_to_phones(room, {'type': 'agent_status', 'online': True, 'timestamp': int(time.time() * 1000)})
            elif self.role == 'phone':
                room['phones'].add(self)
                print(f"[Phone] Connected to room {self.room_id} (total: {len(room['phones'])})")
                # 告知 agent 状态
                self.send_json({'type': 'agent_status', 'online': room['agent'] is not None, 'timestamp': int(time.time() * 1000)})

        buf = b''
        try:
            while self.alive:
                try:
                    self.conn.settimeout(30.0)
                    data = self.conn.recv(65536)
                    if not data:
                        break
                    buf += data

                    while True:
                        result = ws_decode_frame(buf)
                        if result is None:
                            break
                        opcode, payload, consumed = result
                        buf = buf[consumed:]

                        if opcode == 0x1:  # 文本
                            self._handle_message(payload.decode('utf-8', errors='replace'))
                        elif opcode == 0x8:  # 关闭
                            self.alive = False
                            break
                        elif opcode == 0x9:  # Ping -> Pong
                            self._send_raw(ws_encode_frame(payload, opcode=0xA))

                except socket.timeout:
                    # 发送 ping 保活
                    try:
                        self._send_raw(ws_encode_frame(b'', opcode=0x9))
                    except Exception:
                        break
                    continue
                except (ConnectionResetError, BrokenPipeError, OSError):
                    break
        finally:
            self._cleanup(room)

    def send_json(self, data):
        """发送 JSON"""
        try:
            frame = ws_encode_frame(json.dumps(data, ensure_ascii=False))
            self._send_raw(frame)
        except Exception:
            self.alive = False

    def _send_raw(self, data):
        """线程安全地发送原始数据"""
        with self._send_lock:
            self.conn.sendall(data)

    def close(self):
        self.alive = False
        try:
            self.conn.close()
        except Exception:
            pass

    def _handle_message(self, text):
        """转发消息"""
        room = rooms.get(self.room_id)
        if not room:
            return

        room['last_activity'] = time.time()

        try:
            msg = json.loads(text)
        except json.JSONDecodeError:
            self.send_json({'type': 'error', 'message': 'Invalid JSON'})
            return

        if self.role == 'phone':
            # 手机 → Agent
            agent = room['agent']
            if agent and agent.alive:
                msg['_from'] = 'phone'
                msg['_timestamp'] = int(time.time() * 1000)
                agent.send_json(msg)
            else:
                self.send_json({'type': 'error', 'message': 'Agent is offline'})

        elif self.role == 'agent':
            # Agent → 所有手机
            msg['_from'] = 'agent'
            msg['_timestamp'] = int(time.time() * 1000)
            self._broadcast_to_phones(room, msg)

    def _broadcast_to_phones(self, room, msg):
        """广播到房间内所有手机"""
        data = json.dumps(msg, ensure_ascii=False)
        frame = ws_encode_frame(data)
        dead = []
        for phone in list(room['phones']):
            try:
                phone._send_raw(frame)
            except Exception:
                dead.append(phone)
        for d in dead:
            room['phones'].discard(d)

    def _cleanup(self, room):
        """断开连接时清理"""
        with rooms_lock:
            if self.role == 'agent':
                if room.get('agent') is self:
                    room['agent'] = None
                    print(f"[Agent] Disconnected from room {self.room_id}")
                    self._broadcast_to_phones(room, {'type': 'agent_status', 'online': False, 'timestamp': int(time.time() * 1000)})
            elif self.role == 'phone':
                room['phones'].discard(self)
                print(f"[Phone] Disconnected from room {self.room_id} (remaining: {len(room['phones'])})")
        try:
            self.conn.close()
        except Exception:
            pass


# ═══════════════════════════════════════════
#  手机端 HTML（内嵌）
# ═══════════════════════════════════════════

PHONE_HTML = r'''<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
<title>WorkBuddy Remote</title>
<style>
  :root {
    --bg: #0d1117; --surface: #161b22; --surface2: #21262d;
    --border: #30363d; --text: #e6edf3; --text2: #8b949e;
    --accent: #58a6ff; --green: #3fb950; --red: #f85149; --yellow: #d29922;
    --font-mono: 'SF Mono', 'Cascadia Code', 'Fira Code', Consolas, monospace;
  }
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Helvetica, Arial, sans-serif;
    background: var(--bg); color: var(--text);
    height: 100vh; height: 100dvh;
    display: flex; flex-direction: column; overflow: hidden;
    -webkit-font-smoothing: antialiased;
  }
  .header {
    display: flex; align-items: center; justify-content: space-between;
    padding: 12px 16px; background: var(--surface);
    border-bottom: 1px solid var(--border); flex-shrink: 0;
  }
  .header h1 { font-size: 16px; font-weight: 600; display: flex; align-items: center; gap: 8px; }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--red); transition: background 0.3s; }
  .dot.on { background: var(--green); }
  .dot.wait { background: var(--yellow); animation: pulse 1.5s infinite; }
  @keyframes pulse { 0%,100% { opacity: 1; } 50% { opacity: 0.4; } }
  .hbtn { background: var(--surface2); border: 1px solid var(--border); color: var(--text2); font-size: 12px; padding: 4px 10px; border-radius: 6px; cursor: pointer; }
  .hbtn:active { background: var(--border); }
  .quick { padding: 8px 16px; display: flex; gap: 8px; overflow-x: auto; flex-shrink: 0; border-bottom: 1px solid var(--border); scrollbar-width: none; }
  .quick::-webkit-scrollbar { display: none; }
  .qb { flex-shrink: 0; padding: 6px 14px; background: var(--surface); border: 1px solid var(--border); border-radius: 16px; color: var(--text2); font-size: 13px; cursor: pointer; white-space: nowrap; }
  .qb:active { background: var(--surface2); color: var(--text); }
  .term { flex: 1; overflow-y: auto; padding: 12px 16px; font-family: var(--font-mono); font-size: 13px; line-height: 1.5; -webkit-overflow-scrolling: touch; }
  .term::-webkit-scrollbar { width: 4px; }
  .term::-webkit-scrollbar-thumb { background: var(--border); border-radius: 2px; }
  .te { margin-bottom: 12px; }
  .tc { color: var(--green); word-break: break-all; }
  .tc::before { content: '$ '; color: var(--accent); }
  .to { color: var(--text2); white-space: pre-wrap; word-break: break-all; margin-top: 2px; }
  .tr { color: var(--red); white-space: pre-wrap; word-break: break-all; margin-top: 2px; }
  .ti { color: var(--accent); font-style: italic; margin-top: 2px; }
  .ts { color: var(--yellow); font-style: italic; margin-bottom: 8px; }
  .sp::after { content: ''; display: inline-block; width: 6px; height: 12px; background: var(--accent); animation: blink 1s infinite; margin-left: 4px; vertical-align: middle; }
  @keyframes blink { 0%,100% { opacity: 1; } 50% { opacity: 0; } }
  .ibar { display: flex; gap: 8px; padding: 8px 16px 12px; padding-bottom: max(12px, env(safe-area-inset-bottom)); background: var(--surface); border-top: 1px solid var(--border); flex-shrink: 0; }
  .ibar input { flex: 1; padding: 10px 14px; background: var(--bg); border: 1px solid var(--border); border-radius: 8px; color: var(--text); font-size: 15px; font-family: var(--font-mono); outline: none; }
  .ibar input:focus { border-color: var(--accent); }
  .sbtn { padding: 10px 18px; background: var(--accent); color: #fff; border: none; border-radius: 8px; font-size: 15px; font-weight: 600; cursor: pointer; flex-shrink: 0; }
  .sbtn:disabled { opacity: 0.4; }
  .sbtn:active:not(:disabled) { opacity: 0.8; }
  .mo { display: none; position: fixed; inset: 0; background: rgba(0,0,0,0.6); z-index: 100; align-items: center; justify-content: center; padding: 20px; }
  .mo.show { display: flex; }
  .md { background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 20px; max-width: 400px; width: 100%; max-height: 80vh; overflow-y: auto; }
  .md h2 { font-size: 16px; margin-bottom: 12px; }
  .md .rw { display: flex; justify-content: space-between; padding: 6px 0; border-bottom: 1px solid var(--border); font-size: 13px; }
  .md .rw span:first-child { color: var(--text2); }
  .md .rw span:last-child { font-family: var(--font-mono); color: var(--text); }
  .mc { margin-top: 16px; width: 100%; padding: 10px; background: var(--surface2); border: 1px solid var(--border); color: var(--text); border-radius: 8px; font-size: 14px; cursor: pointer; }
</style>
</head>
<body>
<div class="header">
  <h1><span class="dot" id="dot"></span>WorkBuddy Remote</h1>
  <div style="display:flex;gap:8px">
    <button class="hbtn" onclick="getSI()">Info</button>
    <button class="hbtn" onclick="document.getElementById('term').innerHTML='';sys('Cleared.')">Clear</button>
  </div>
</div>
<div class="quick">
  <button class="qb" onclick="qc('pwd')">pwd</button>
  <button class="qb" onclick="qc('ls -la')">ls</button>
  <button class="qb" onclick="qc('git status')">git st</button>
  <button class="qb" onclick="qc('git log --oneline -10')">git log</button>
  <button class="qb" onclick="qc('df -h')">disk</button>
  <button class="qb" onclick="qc('ps aux | head -20')">ps</button>
  <button class="qb" onclick="qc('uptime')">uptime</button>
</div>
<div class="term" id="term"></div>
<div class="ibar">
  <input id="inp" placeholder="Enter command..." onkeydown="if(event.key==='Enter')run()" autocomplete="off" autocorrect="off" autocapitalize="off" spellcheck="false">
  <button class="sbtn" id="btn" onclick="run()" disabled>Run</button>
</div>
<div class="mo" id="sim">
  <div class="md"><h2>System Info</h2><div id="sib"></div>
  <button class="mc" onclick="document.getElementById('sim').classList.remove('show')">Close</button></div>
</div>
<script>
let ws,n=0,pd=new Map(),connected=false;
const $=id=>document.getElementById(id);
const P=new URLSearchParams(location.search);

// 从 URL 参数获取连接信息（Agent 启动时会打印完整 URL）
const room=P.get('room')||'', secret=P.get('secret')||'';

function init(){
  if(!room||!secret){sys('Missing room/secret in URL. Use the link printed by agent.py'); return;}
  const proto=location.protocol==='https:'?'wss:':'ws:';
  const url=proto+'//'+location.host+'/ws?room='+room+'&role=phone&secret='+secret;
  sys('Connecting...');
  $('dot').className='dot wait';
  ws=new WebSocket(url);
  ws.onopen=()=>{connected=true;$('btn').disabled=false;sys('Connected to relay. Waiting for agent...');};
  ws.onclose=()=>{connected=false;$('btn').disabled=true;$('dot').className='dot';sys('Disconnected. Retrying in 5s...');setTimeout(init,5000);};
  ws.onerror=()=>{};
  ws.onmessage=e=>{
    let m;try{m=JSON.parse(e.data);}catch(x){return;}
    if(m.type==='agent_status'){
      $('dot').className=m.online?'dot on':'dot wait';
      sys(m.online?'Agent online! Ready.':'Agent offline.');
    } else if(m.type==='exec_output'){
      let p=pd.get(m.id);if(!p)return;
      let d=document.createElement('div');
      d.className=m.stream==='stderr'?'tr':'to';
      d.textContent=m.data;p.el.appendChild(d);sc();
    } else if(m.type==='exec_result'){
      let p=pd.get(m.id);if(!p)return;
      let sp=p.el.querySelector('.sp');if(sp)sp.remove();
      if(m.stdout&&!p.el.querySelector('.to')){let d=document.createElement('div');d.className='to';d.textContent=m.stdout;p.el.appendChild(d);}
      if(m.stderr&&!p.el.querySelector('.tr')){let d=document.createElement('div');d.className='tr';d.textContent=m.stderr;p.el.appendChild(d);}
      if(m.error){let d=document.createElement('div');d.className='tr';d.textContent='Error: '+m.error;p.el.appendChild(d);}
      if(m.code!==undefined&&m.code!==0){let d=document.createElement('div');d.className='ti';d.textContent='exit: '+m.code;p.el.appendChild(d);}
      pd.delete(m.id);sc();
    } else if(m.type==='system_info_result'){showSI(m.info);}
    else if(m.type==='error'){sys('Error: '+m.message);}
  };
}
function run(){
  let cmd=$('inp').value.trim();if(!cmd||!ws||ws.readyState!==1)return;
  $('inp').value='';
  let id='c'+(++n),entry=document.createElement('div');entry.className='te';
  let c=document.createElement('div');c.className='tc';c.textContent=cmd;entry.appendChild(c);
  let o=document.createElement('div');let sp=document.createElement('span');sp.className='sp';sp.textContent='Running...';o.appendChild(sp);
  entry.appendChild(o);$('term').appendChild(entry);sc();
  pd.set(id,{el:o});ws.send(JSON.stringify({type:'exec',id:id,command:cmd}));
}
function qc(cmd){$('inp').value=cmd;run();}
function getSI(){if(ws&&ws.readyState===1)ws.send(JSON.stringify({type:'system_info',id:'si'+(++n)}));}
function sys(t){let d=document.createElement('div');d.className='ts';d.textContent='['+new Date().toLocaleTimeString()+'] '+t;$('term').appendChild(d);sc();}
function sc(){let t=$('term');requestAnimationFrame(()=>{t.scrollTop=t.scrollHeight});}
function fB(b){return b<1024?b+' B':b<1048576?(b/1024).toFixed(1)+' KB':(b/1048576).toFixed(1)+' MB';}
function showSI(i){
  let rows=[['Host',i.hostname],['Platform',i.platform+' ('+i.arch+')'],['User',i.user],['CPUs',i.cpus],
    ['Memory',fB(i.freeMem)+' free / '+fB(i.totalMem)+' total'],
    ['Uptime',Math.floor(i.uptime/3600)+'h '+Math.floor((i.uptime%3600)/60)+'m'],
    ['Runtime',i.nodeVersion],['Work Dir',i.workDir]];
  $('sib').innerHTML=rows.map(r=>'<div class="rw"><span>'+r[0]+'</span><span>'+r[1]+'</span></div>').join('');
  $('sim').classList.add('show');
}
init();
</script>
</body>
</html>'''


# ═══════════════════════════════════════════
#  HTTP + WebSocket 服务器
# ═══════════════════════════════════════════

class RequestHandler(http.server.BaseHTTPRequestHandler):
    """处理 HTTP 请求 + WebSocket 升级"""

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        params = parse_qs(parsed.query)

        # WebSocket 升级
        if path == '/ws' and 'upgrade' in self.headers.get('Connection', '').lower():
            self._upgrade_websocket(params)
            return

        # 健康检查
        if path == '/health':
            with rooms_lock:
                room_count = len(rooms)
            data = json.dumps({'status': 'ok', 'rooms': room_count}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', len(data))
            self.end_headers()
            self.wfile.write(data)
            return

        # 手机端页面
        if path == '/' or path == '/index.html':
            data = PHONE_HTML.encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.send_header('Content-Length', len(data))
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(data)
            return

        self.send_error(404)

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path

        # 创建房间
        if path == '/api/room':
            room_id, secret = create_room()
            data = json.dumps({'roomId': room_id, 'secret': secret}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', len(data))
            self.end_headers()
            self.wfile.write(data)
            return

        self.send_error(404)

    def _upgrade_websocket(self, params):
        """WebSocket 握手 + 连接处理"""
        room_id = params.get('room', [None])[0]
        role = params.get('role', [None])[0]
        secret = params.get('secret', [None])[0]

        if not room_id or not role or not secret:
            self.send_error(400, 'Missing params: room, role, secret')
            return

        with rooms_lock:
            room = rooms.get(room_id)

        if not room:
            self.send_error(404, 'Room not found')
            return

        if room['secret'] != secret:
            self.send_error(403, 'Invalid secret')
            return

        if role not in ('agent', 'phone'):
            self.send_error(400, 'Invalid role')
            return

        # 执行 WebSocket 握手
        key = self.headers.get('Sec-WebSocket-Key', '')
        if not key:
            self.send_error(400, 'Missing Sec-WebSocket-Key')
            return

        accept = base64.b64encode(
            hashlib.sha1((key + '258EAFA5-E914-47DA-95CA-5AB9FC6C6A34').encode()).digest()
        ).decode()

        response = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept}\r\n"
            "\r\n"
        )
        self.wfile.write(response.encode())
        self.wfile.flush()

        # 交给 WebSocket 处理器（阻塞直到断开）
        handler = WebSocketHandler(self.request, self.client_address, role, room_id)
        handler.run()

    def log_message(self, format, *args):
        """只记录关键日志"""
        pass


class ThreadedHTTPServer(http.server.HTTPServer):
    """多线程 HTTP 服务器"""
    allow_reuse_address = True
    request_queue_size = 128

    def process_request(self, request, client_address):
        t = threading.Thread(target=self._handle, args=(request, client_address), daemon=True)
        t.start()

    def _handle(self, request, client_address):
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        try:
            self.shutdown_request(request)
        except Exception:
            pass


# ═══════════════════════════════════════════
#  启动
# ═══════════════════════════════════════════

def main():
    print(f"\n{'='*54}")
    print(f"  WorkBuddy Relay Server (Python)")
    print(f"  Zero dependencies, pure stdlib")
    print(f"{'='*54}")
    print(f"  Port: {PORT}")
    print(f"  Health: http://localhost:{PORT}/health")
    print(f"  Create room: POST http://localhost:{PORT}/api/room")
    print(f"{'='*54}\n")
    print(f"[Server] Listening on 0.0.0.0:{PORT}...")
    print(f"[Server] Press Ctrl+C to stop\n")

    server = ThreadedHTTPServer(('0.0.0.0', PORT), RequestHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[Server] Shutting down...")
        server.shutdown()


if __name__ == '__main__':
    main()
