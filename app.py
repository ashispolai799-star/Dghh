import os, json, time, asyncio, re
from collections import deque
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
import aiohttp, websockets

APP = FastAPI(title="RAVEN", version="1.3.0")
PUMP = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPSWAP = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
WSS = os.getenv("SOLANA_WSS_URL", "wss://api.mainnet-beta.solana.com")
START_SOL = float(os.getenv("PAPER_START_SOL", "1.0"))
MIN_SCORE = int(os.getenv("MIN_SCORE", "88"))

S = {"running":False,"connected":False,"mode":"PAPER","scanner":"OFF","capital":START_SOL,
     "equity":START_SOL,"pnl":0.0,"fees":0.0,"trades":0,"wins":0,"positions":[],
     "candidates":[],"events":deque(maxlen=100),"errors":deque(maxlen=30)}
TOKENS = {}

def log(x): S["events"].appendleft(time.strftime("%H:%M:%S")+"  "+x)
def err(x): S["errors"].appendleft(time.strftime("%H:%M:%S")+"  "+x); log("ERROR · "+x)

def score(logs):
    t=" ".join(logs).lower(); n=50
    if "create" in t: n+=25
    if "buy" in t: n+=10
    if "migrate" in t: n+=12
    if "sell" in t: n-=5
    return max(0,min(99,n))

def mint_from_logs(logs):
    for x in logs:
        m=re.search(r"(?:mint|basemint|token)[=: ]+([1-9A-HJ-NP-Za-km-z]{32,44})",x,re.I)
        if m: return m.group(1)
    return None

async def dex(mint):
    if not mint:return None
    try:
        async with aiohttp.ClientSession() as c:
            async with c.get("https://api.dexscreener.com/latest/dex/tokens/"+mint,timeout=7) as r:
                if r.status!=200:return None
                d=await r.json()
                p=[x for x in (d.get("pairs") or []) if x.get("chainId")=="solana"]
                return max(p,key=lambda x:float((x.get("liquidity") or {}).get("usd") or 0)) if p else None
    except Exception:return None

async def process_event(program,sig,logs):
    sc=score(logs); mint=mint_from_logs(logs); pair=await dex(mint)
    base=(pair or {}).get("baseToken") or {}; sym=base.get("symbol") or (mint[:6] if mint else "UNKNOWN")
    price=float((pair or {}).get("priceUsd") or 0)
    item={"symbol":sym,"mint":mint,"score":sc,"program":"Pump.fun" if program==PUMP else "PumpSwap",
          "price":price,"liquidity":float(((pair or {}).get("liquidity") or {}).get("usd") or 0),
          "url":(pair or {}).get("url") or ("https://solscan.io/tx/"+sig if sig else ""),
          "action":"PAPER BUY CANDIDATE" if S["running"] and sc>=MIN_SCORE else "WATCH"}
    TOKENS[mint or sig]=item
    S["candidates"]=sorted(TOKENS.values(),key=lambda x:x["score"],reverse=True)[:25]
    log(f"EVENT · {item['program']} · {sym} · score {sc} · {item['action']}")
    if item["action"].startswith("PAPER BUY") and not S["positions"] and S["capital"]>0:
        size=min(.10,S["capital"]*.10); S["capital"]-=size
        S["positions"].append({"key":mint or sig,"symbol":sym,"entry":price,"size":size,"opened":time.time()})
        S["trades"]+=1; log(f"PAPER BUY · {sym} · {size:.3f} SOL")

async def stream():
    while True:
        if not S["running"]: S["connected"]=False; await asyncio.sleep(1); continue
        try:
            async with websockets.connect(WSS,ping_interval=20,ping_timeout=20,max_size=8000000) as ws:
                S["connected"]=True; S["scanner"]="RUNNING"; log("WSS CONNECTED · Pump.fun + PumpSwap")
                await ws.send(json.dumps({"jsonrpc":"2.0","id":1,"method":"logsSubscribe","params":[{"mentions":[PUMP]},{"commitment":"processed"}]}))
                await ws.send(json.dumps({"jsonrpc":"2.0","id":2,"method":"logsSubscribe","params":[{"mentions":[PUMPSWAP]},{"commitment":"processed"}]}))
                while S["running"]:
                    m=json.loads(await asyncio.wait_for(ws.recv(),timeout=35))
                    if m.get("method")!="logsNotification":continue
                    v=m.get("params",{}).get("result",{}).get("value",{})
                    if v.get("err") is not None:continue
                    logs=v.get("logs") or []; text=" ".join(logs).lower()
                    program=PUMPSWAP if ("pump_amm" in text or "pumpswap" in text) else PUMP
                    await process_event(program,v.get("signature"),logs)
        except Exception as e:
            S["connected"]=False; S["scanner"]="RECONNECTING"; err("WSS "+str(e)); await asyncio.sleep(3)

async def manager():
    while True:
        if S["running"] and S["positions"]:
            for p in list(S["positions"]):
                item=TOKENS.get(p["key"]) or {}; px=item.get("price",0)
                if px and p["entry"]:
                    ret=px/p["entry"]-1; age=time.time()-p["opened"]
                    if ret>=.10 or ret<=-.06 or age>=900:
                        fee=p["size"]*.0125; net=p["size"]*ret-fee
                        S["capital"]+=p["size"]+net; S["pnl"]+=net; S["fees"]+=fee
                        if net>0:S["wins"]+=1
                        S["positions"].remove(p); log(f"PAPER SELL · {p['symbol']} · {net:+.4f} SOL")
        S["equity"]=S["capital"]+sum(x["size"] for x in S["positions"]); await asyncio.sleep(1)

@APP.on_event("startup")
async def boot():
    asyncio.create_task(stream()); asyncio.create_task(manager())

@APP.get("/",response_class=HTMLResponse)
async def home(): return HTMLResponse(UI)

@APP.get("/healthz")
async def healthz(): return {"ok":True,"mode":S["mode"],"running":S["running"],"connected":S["connected"]}

@APP.get("/api/status")
async def status():
    return JSONResponse({**{k:v for k,v in S.items() if k not in ("events","errors")},
                         "events":list(S["events"]),"errors":list(S["errors"]),
                         "programs":{"pump":PUMP,"pumpswap":PUMPSWAP}})

@APP.post("/api/start")
async def start(): S["running"]=True; S["scanner"]="STARTING"; log("RAVEN STARTED · PAPER MODE"); return {"ok":True}

@APP.post("/api/stop")
async def stop(): S["running"]=False; S["scanner"]="OFF"; log("RAVEN STOPPED · NO NEW TRADES"); return {"ok":True}

@APP.post("/api/reset")
async def reset():
    S.update({"running":False,"connected":False,"scanner":"OFF","capital":START_SOL,"equity":START_SOL,
              "pnl":0.0,"fees":0.0,"trades":0,"wins":0,"positions":[],"candidates":[]})
    S["events"].clear(); S["errors"].clear(); TOKENS.clear(); return {"ok":True}

UI = '<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">\n<title>RAVEN</title><style>\nbody{margin:0;background:#06060a;color:#eee;font:14px system-ui}.w{max-width:1200px;margin:auto;padding:20px}\nheader{display:flex;justify-content:space-between;align-items:center;gap:12px}.logo{font-size:30px;font-weight:900;letter-spacing:.28em}\nbutton{padding:11px 15px;margin:3px;border-radius:10px;background:#111;color:#fff;border:1px solid #444;font-weight:700}\n.start{color:#43e6a0;border-color:#43e6a0}.stop{color:#ff5c75;border-color:#ff5c75}\n.status,.card{background:#0d0d13;border:1px solid #24242d;border-radius:15px;padding:15px;margin-top:12px}\n.grid{display:grid;grid-template-columns:repeat(5,1fr);gap:10px}.v{font-size:23px;font-weight:800;margin-top:5px}.muted{color:#8e8e9e}\n.main{display:grid;grid-template-columns:1.35fr .8fr;gap:12px}.row{display:grid;grid-template-columns:1fr auto auto;gap:12px;padding:12px;border-bottom:1px solid #222}\n.green{color:#43e6a0}.cyan{color:#3bd8ff}.events{font:12px monospace;max-height:560px;overflow:auto}.event{padding:4px 0;color:#aaa}\n@media(max-width:800px){.grid{grid-template-columns:repeat(2,1fr)}.main{grid-template-columns:1fr}header{flex-direction:column;align-items:flex-start}}\n</style></head><body><div class="w"><header><div><div class="logo">RAVEN</div><div class="muted">AUTONOMOUS SOLANA MARKET HUNTER · PAPER</div></div>\n<div><button class="start" onclick="go(\'/api/start\')">START RAVEN</button><button class="stop" onclick="go(\'/api/stop\')">STOP TRADING</button></div></header>\n<div class="status"><b id="st">STANDBY</b> · WSS <span id="ws">OFF</span> · Pump.fun + PumpSwap</div>\n<div class="grid"><div class="card">EQUITY<div class="v" id="eq">1.000 SOL</div></div><div class="card">P&L<div class="v" id="pnl">0.000 SOL</div></div>\n<div class="card">TRADES<div class="v" id="tr">0</div></div><div class="card">WIN RATE<div class="v" id="win">—</div></div><div class="card">OPEN<div class="v" id="op">0</div></div></div>\n<div class="main"><div class="card"><b>OPPORTUNITY RADAR</b><div id="cand" style="margin-top:10px">Press START RAVEN to begin.</div></div>\n<div class="card"><b>INTELLIGENCE STREAM</b><div class="events" id="ev"></div></div></div></div>\n<script>\nasync function go(u){await fetch(u,{method:\'POST\'});load()}\nasync function load(){try{let s=await(await fetch(\'/api/status\')).json();st.textContent=s.running?\'HUNTING\':\'STANDBY\';ws.textContent=s.connected?\'CONNECTED\':\'DISCONNECTED\';eq.textContent=s.equity.toFixed(3)+\' SOL\';pnl.textContent=s.pnl.toFixed(3)+\' SOL\';tr.textContent=s.trades;op.textContent=s.positions.length;win.textContent=s.trades?((s.wins/s.trades)*100).toFixed(0)+\'%\':\'—\';cand.innerHTML=(s.candidates||[]).map(x=>\'<div class="row"><div><b>\'+x.symbol+\'</b><div class="muted">\'+x.program+\' · \'+(x.mint||\'mint pending\')+\'</div></div><span class="cyan">\'+x.score+\'</span><strong class="\'+(x.action.includes(\'BUY\')?\'green\':\'\')+\'">\'+x.action+\'</strong></div>\').join(\'\')||\'<span class="muted">No qualifying setups.</span>\';ev.innerHTML=(s.events||[]).map(x=>\'<div class="event">\'+x+\'</div>\').join(\'\')}catch(e){}}\nsetInterval(load,1200);load()\n</script></body></html>'
