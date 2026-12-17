"""
Servidor do Lendas do Sertão (multiplayer pela internet).

Ele só faz o papel de "carteiro": recebe as mensagens de um jogador e entrega
pro amigo (pedido de amizade, aceitar, entrar no mundo, posição, construções).
Não guarda nada no disco.

Rodar no PC:      pip install websockets  &&  python server.py
No Render:        Build:  pip install -r requirements.txt
                  Start:  python server.py
O endereço pra colocar no jogo fica:  wss://SEU-SERVICO.onrender.com
"""
import asyncio
import json
import os
from http import HTTPStatus

from websockets.asyncio.server import serve
from websockets.http11 import Response
from websockets.datastructures import Headers

players = {}        # id -> {"ws", "name", "hosting"}
rooms = {}          # id do dono do mundo -> set(ids dos amigos dentro)
member_of = {}      # id do amigo -> id do dono do mundo
pending = {}        # pedidos de amizade guardados pra quem estava offline

# Duas pessoinhas de teste, sempre online. Mande pedido pra elas pra testar:
# elas aceitam na hora.
BOTS = {
    "1234567890": "Zé Teste",
    "9876543210": "Maria Teste",
}


async def send(pid, data):
    p = players.get(pid)
    if not p:
        return False
    try:
        await p["ws"].send(json.dumps(data))
        return True
    except Exception:
        return False


async def leave_room(pid):
    host = member_of.pop(pid, None)
    if host and host in rooms:
        rooms[host].discard(pid)
        for other in [host] + list(rooms[host]):
            await send(other, {"t": "left", "from": pid})


async def close_room(host):
    members = rooms.pop(host, set())
    for m in members:
        member_of.pop(m, None)
        await send(m, {"t": "closed", "from": host})


async def handle(ws):
    pid = None
    try:
        async for raw in ws:
            try:
                d = json.loads(raw)
            except Exception:
                continue
            t = d.get("t")
            if t == "hello":
                pid = str(d.get("id", ""))[:12]
                if not pid:
                    continue
                old = players.get(pid)
                if old and old["ws"] is not ws:
                    try:
                        await old["ws"].close()
                    except Exception:
                        pass
                players[pid] = {"ws": ws, "name": str(d.get("name", "Jogador"))[:20], "hosting": False}
                await send(pid, {"t": "ok"})
                for req in pending.pop(pid, []):
                    await send(pid, req)
                continue
            if pid is None:
                continue
            me = players[pid]
            to = str(d.get("to", ""))
            if t == "who":
                out = []
                for fid in d.get("ids", [])[:200]:
                    if fid in BOTS:
                        out.append({"id": fid, "online": True, "hosting": False, "name": BOTS[fid]})
                        continue
                    p = players.get(fid)
                    out.append({"id": fid, "online": p is not None, "hosting": bool(p and p["hosting"]),
                                "name": p["name"] if p else ""})
                await send(pid, {"t": "status", "list": out})
            elif t == "find":
                fid = str(d.get("id", ""))
                p = players.get(fid)
                nm = BOTS.get(fid) or (p["name"] if p else "")
                await send(pid, {"t": "found", "id": fid, "name": nm, "only": bool(d.get("only"))})
            elif t == "req" and to in BOTS:
                await send(pid, {"t": "acc", "from": to, "name": BOTS[to]})
            elif t in ("req", "acc", "no"):
                msg = {"t": t, "from": pid, "name": me["name"]}
                if not await send(to, msg) and t in ("req", "acc"):
                    pending.setdefault(to, [])
                    if msg not in pending[to] and len(pending[to]) < 30:
                        pending[to].append(msg)
            elif t == "host":
                me["hosting"] = bool(d.get("on"))
                if me["hosting"]:
                    rooms.setdefault(pid, set())
                else:
                    await close_room(pid)
            elif t == "join":
                host = players.get(to)
                if not host or not host["hosting"]:
                    await send(pid, {"t": "err", "msg": "Seu amigo não está com o mundo aberto agora."})
                else:
                    await send(to, {"t": "join", "from": pid, "name": me["name"]})
            elif t == "admit":
                if pid in rooms and to in players:
                    await leave_room(to)
                    rooms[pid].add(to)
                    member_of[to] = pid
                    await send(to, {"t": "welcome", "from": pid, "d": d.get("d", {})})
            elif t == "deny":
                await send(to, {"t": "denied", "from": pid})
            elif t == "leave":
                await leave_room(pid)
            elif t == "room":
                host = pid if pid in rooms else member_of.get(pid)
                if host and host in rooms:
                    msg = json.dumps({"t": "room", "from": pid, "d": d.get("d", {})})
                    for other in [host] + list(rooms[host]):
                        if other != pid and other in players:
                            try:
                                await players[other]["ws"].send(msg)
                            except Exception:
                                pass
    except Exception:
        pass
    finally:
        if pid and players.get(pid, {}).get("ws") is ws:
            await leave_room(pid)
            if pid in rooms:
                await close_room(pid)
            players.pop(pid, None)


def health(connection, request):
    # O Render faz um GET normal pra ver se o servidor está vivo
    if request.headers.get("Upgrade", "").lower() != "websocket":
        body = "Servidor do Lendas do Sertao: online (%d jogadores)\n" % len(players)
        return Response(HTTPStatus.OK, "OK", Headers([("Content-Type", "text/plain")]), body.encode())
    return None


async def main():
    port = int(os.environ.get("PORT", "8000"))
    async with serve(handle, "0.0.0.0", port, process_request=health, ping_interval=20, max_size=2 ** 20):
        print("Servidor rodando na porta", port)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
