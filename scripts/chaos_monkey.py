# Chaos monkey: cada tanto mata un contenedor del tp al azar, para ver que el sistema se recupera.
# No toca rabbitmq (se asume confiable), los clientes (son el usuario, no el sistema) ni el gateway
# (no tolera caidas: tiene las conexiones con los clientes).

# Uso:
#   python3 scripts/chaos_monkey.py                      mata uno cada 10s
#   python3 scripts/chaos_monkey.py --interval 5         mata uno cada 5s
#   python3 scripts/chaos_monkey.py --only stopwords     solo mata stopwords_*
#   python3 scripts/chaos_monkey.py --count 2            mata 2 a la vez
#   python3 scripts/chaos_monkey.py --exclude join,sorter no mata join_* ni sorter_*
#   python3 scripts/chaos_monkey.py --cooldown 20        no vuelve a matar al mismo hasta 20s despues
#   python3 scripts/chaos_monkey.py --delay 10           espera 10s antes del primer ataque

import argparse
import random
import subprocess
import time

EXCLUDED = ('rabbitmq', 'client_', 'gateway')
# los monitors se reviven entre ellos y son los unicos que reviven al resto: si mueren todos a la vez
# no vuelve nadie. Eso esta fuera de lo que se tolera, asi que siempre se deja al menos uno vivo
MONITOR = 'monitor_'


def running_services():
    # nombres de los servicios del compose que estan corriendo (ej. filter_0)
    out = subprocess.run(['docker', 'compose', 'ps', '--status', 'running', '--format', '{{.Service}}'],
                         capture_output=True, text=True, check=True).stdout
    return [s for s in out.split() if not s.startswith(EXCLUDED)]


def kill(service):
    subprocess.run(['docker', 'compose', 'kill', service], capture_output=True, check=True)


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
    args = parser.parse_args()

    excluded = tuple(prefix for prefix in args.exclude.split(',') if prefix)
    last_kill = {}  # servicio -> cuando se lo mato por ultima vez

    time.sleep(args.delay)
    while True:
        time.sleep(args.interval)
        now = time.time()
        running = running_services()
        monitors_alive = sum(1 for s in running if s.startswith(MONITOR))
        candidates = [s for s in running
                      if s.startswith(args.only) and not (excluded and s.startswith(excluded))
                      and now - last_kill.get(s, 0) >= args.cooldown]
        if not candidates:
            print('no hay nada para matar', flush=True)
            continue
        random.shuffle(candidates)
        killed = 0
        for service in candidates:
            if killed == args.count:
                break
            if service.startswith(MONITOR):
                if monitors_alive <= 1:
                    continue  # es el ultimo monitor vivo
                monitors_alive -= 1
            kill(service)
            killed += 1
            last_kill[service] = time.time()
            print(f'{time.strftime("%H:%M:%S")} mate a {service}', flush=True)


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        pass
