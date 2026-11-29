# Chaos monkey: cada tanto mata un contenedor del tp al azar, para ver que el sistema se recupera.
# No toca rabbitmq (se asume confiable) ni los clientes (son el usuario, no el sistema).

# Uso:
#   python3 scripts/chaos_monkey.py                      mata uno cada 10s
#   python3 scripts/chaos_monkey.py --interval 5         mata uno cada 5s
#   python3 scripts/chaos_monkey.py --only stopwords     solo mata stopwords_*
#   python3 scripts/chaos_monkey.py --count 2            mata 2 a la vez
#   python3 scripts/chaos_monkey.py --exclude gateway    no mata gateway_*
#
#   python3 scripts/chaos_monkey.py --exclude image_downloader,gateway --count 2 --interval 5 (por ahora)

import argparse
import random
import subprocess
import time

EXCLUDED = ('rabbitmq', 'client_', 'monitor')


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
    args = parser.parse_args()

    excluded = tuple(prefix for prefix in args.exclude.split(',') if prefix)

    while True:
        time.sleep(args.interval)
        candidates = [s for s in running_services()
                      if s.startswith(args.only) and not (excluded and s.startswith(excluded))]
        if not candidates:
            print('no hay nada para matar')
            continue
        for service in random.sample(candidates, min(args.count, len(candidates))):
            kill(service)
            print(f'{time.strftime("%H:%M:%S")} mate a {service}', flush=True)


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        pass
