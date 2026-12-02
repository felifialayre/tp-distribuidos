# Chaos monkey: cada tanto mata un contenedor del tp al azar, para ver que el sistema se recupera.
# No toca rabbitmq (se asume confiable), los clientes (son el usuario, no el sistema) ni el gateway
# (no tolera caidas: tiene las conexiones con los clientes).
# Ademas va mostrando lo que hacen los monitors: a quien levantan (y cuanto tardaron desde que se lo
# mato) y cuando cambia el lider.

# Uso:
#   python3 scripts/chaos_monkey.py                      mata uno cada 10s
#   python3 scripts/chaos_monkey.py --interval 5         mata uno cada 5s
#   python3 scripts/chaos_monkey.py --only stopwords     solo mata stopwords_*
#   python3 scripts/chaos_monkey.py --count 2            mata 2 a la vez
#   python3 scripts/chaos_monkey.py --exclude join,sorter no mata join_* ni sorter_*
#   python3 scripts/chaos_monkey.py --cooldown 20        no vuelve a matar al mismo hasta 20s despues
#   python3 scripts/chaos_monkey.py --delay 10           espera 10s antes del primer ataque
#   python3 scripts/chaos_monkey.py --leader-every 5     cada 5 ataques mata al monitor lider

import argparse
import random
import re
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone

EXCLUDED = ('rabbitmq', 'client_', 'gateway')
# los monitors se reviven entre ellos y son los unicos que reviven al resto: si mueren todos a la vez
# no vuelve nadie. Eso esta fuera de lo que se tolera, asi que siempre se deja al menos uno vivo
MONITOR = 'monitor_'
WATCH_INTERVAL = 1  # cada cuantos segundos se leen los logs de los monitors


class State:
    # lo comparten el loop que mata y el hilo que mira los monitors
    def __init__(self):
        self.lock = threading.Lock()
        self.killed_at = {}  # servicio -> cuando se lo mato, hasta que un monitor lo levanta
        self.leader = None   # ej. monitor_2, segun el ultimo "New leader" de los logs


def say(state, text):
    with state.lock:
        print(text, flush=True)


def compose_services():
    out = subprocess.run(['docker', 'compose', 'config', '--services'],
                         capture_output=True, text=True, check=True).stdout
    return out.split()


def running_services():
    result = subprocess.run(['docker', 'compose', 'ps', '--status', 'running', '--format', '{{.Service}}'],
                            capture_output=True, text=True)
    if result.returncode != 0:
        return None # si justo un monitor esta recreando un contenedor (se borro el viejo y todavia no esta el nuevo)
    return [s for s in result.stdout.split() if not s.startswith(EXCLUDED)]


def kill(service):
    # False si no se pudo, por lo mismo que en running_services
    return subprocess.run(['docker', 'compose', 'kill', service], capture_output=True).returncode == 0


def parse_timestamp(text):
    # docker da nanosegundos (2026-12-01T19:16:13.123456789Z) y datetime acepta hasta microsegundos
    text = re.sub(r'(\.\d{6})\d*', r'\1', text.rstrip('Z'))
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)


def watch_monitors(state, monitors):
    # cada segundo lee los logs nuevos de los monitors. Los de un monitor que se mato siguen estando
    # (el contenedor es el mismo cuando lo levantan), asi que no se pierde nada por mirar asi
    seen = set()
    #arranca 2 mins atras para leer la primera eleccion
    since = datetime.now(timezone.utc) - timedelta(minutes=2)
    while True:
        out = subprocess.run(['docker', 'compose', 'logs', '--no-color', '--timestamps',
                              '--since', since.strftime('%Y-%m-%dT%H:%M:%SZ'), *monitors],
                             capture_output=True, text=True).stdout #pide logs de los monitores
        events = []
        for line in out.splitlines():
            if '|' not in line:
                continue
            monitor, rest = (part.strip() for part in line.split('|', 1))
            if ' ' not in rest or (monitor, rest) in seen: #se pueden superponer
                continue
            seen.add((monitor, rest))
            stamp, message = rest.split(' ', 1)
            events.append((parse_timestamp(stamp), monitor, message))
        # los de distintos monitors vienen agrupados por monitor: se ordenan por hora
        for when, monitor, message in sorted(events):
            hour = when.astimezone().strftime('%H:%M:%S')
            if 'Node restarted' in message:
                node = message.rsplit('node=', 1)[1].strip() #saca el nombre del nodo
                with state.lock:
                    killed_at = state.killed_at.pop(node, None) #saca cuando lo mato
                after = f' ({when.timestamp() - killed_at:.1f}s despues)' if killed_at else ''
                say(state, f'{hour} {monitor} levanto a {node}{after}')
            elif 'New leader' in message:
                # cada monitor loggea "New leader" cuando se entera, y no se enteran todos a la vez: solo
                # se toma la del que gano (leader == me), que es cuando de verdad asume
                found = re.search(r'leader=(\d+) me=(\d+)', message)
                if not found or found.group(1) != found.group(2):
                    continue
                leader = f'{MONITOR}{found.group(1)}'
                with state.lock:
                    changed = leader is not None and leader != state.leader
                    state.leader = leader if changed else state.leader
                if changed:
                    say(state, f'{hour} nuevo lider: {leader}')
        since = datetime.now(timezone.utc) - timedelta(seconds=10)
        time.sleep(WATCH_INTERVAL)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--interval', type=float, default=10, help='segundos entre cada ataque')
    parser.add_argument('--only', default='', help='solo mata servicios que empiecen con esto (ej. stopwords)')
    parser.add_argument('--count', type=int, default=1, help='cuantos mata en cada ataque')
    parser.add_argument('--exclude', default='', help='no mata los que empiecen con esto (lista separada por comas)')
    # si se mata al mismo nodo mas rapido de lo que tarda en hacer algo util no avanza nunca
    # (ej. el image downloader: ninguna descarga termina en 2s). Cuenta desde que se lo mato,
    # asi que incluye lo que tarda el monitor en relanzarlo
    parser.add_argument('--cooldown', type=float, default=15, help='segundos minimos entre dos muertes del mismo nodo')
    parser.add_argument('--delay', type=float, default=0, help='segundos antes del primer ataque')
    # el lider es el que levanta a los caidos: matarlo fuerza una eleccion. Respeta el cooldown y que
    # quede al menos un monitor vivo, pero no ONLY/EXCLUDE: si se pide, se lo mata igual
    parser.add_argument('--leader-every', type=int, default=0, help='cada cuantos ataques mata al monitor lider (0: nunca)')
    args = parser.parse_args()

    excluded = tuple(prefix for prefix in args.exclude.split(',') if prefix)
    last_kill = {}  # servicio -> cuando se lo mato por ultima vez
    state = State()
    monitors = [s for s in compose_services() if s.startswith(MONITOR)]
    if monitors:
        threading.Thread(target=watch_monitors, args=(state, monitors), daemon=True).start()

    time.sleep(args.delay)
    attack = 0
    while True:
        time.sleep(args.interval)
        attack += 1
        now = time.time()
        running = running_services()
        if running is None:
            continue  # se intenta en el proximo ataque
        monitors_alive = sum(1 for s in running if s.startswith(MONITOR))
        candidates = [s for s in running
                      if s.startswith(args.only) and not (excluded and s.startswith(excluded))
                      and now - last_kill.get(s, 0) >= args.cooldown]
        random.shuffle(candidates)
        with state.lock:
            leader = state.leader
        leader_turn = args.leader_every > 0 and attack % args.leader_every == 0
        if leader_turn and leader in running and now - last_kill.get(leader, 0) >= args.cooldown:
            candidates = [leader] + [s for s in candidates if s != leader]  # el lider va primero
        if not candidates:
            say(state, 'no hay nada para matar')
            continue
        killed = 0
        for service in candidates:
            if killed == args.count:
                break
            if service.startswith(MONITOR) and monitors_alive <= 1:
                continue  # es el ultimo monitor vivo
            if not kill(service):
                continue
            if service.startswith(MONITOR):
                monitors_alive -= 1
            killed += 1
            last_kill[service] = time.time()
            with state.lock:
                state.killed_at[service] = last_kill[service]
            tag = ' (lider)' if service == leader else ''
            say(state, f'{time.strftime("%H:%M:%S")} mate a {service}{tag}')


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        pass
