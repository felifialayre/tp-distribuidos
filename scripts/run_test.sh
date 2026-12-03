#!/usr/bin/env bash
# Corre todo de cero, opcionalmente con el chaos monkey matando nodos, y compara contra expected/.
# Al final muestra un resumen por nodo y guarda los logs de la corrida en logs/<fecha-hora>/.
#
# Se configura con variables de entorno (el Makefile las pasa, ver make test / make test-chaos):
#   CHAOS=1        1 corre el chaos monkey, 0 no mata nada
#   INTERVAL=5     segundos entre cada ataque
#   COUNT=1        cuantos mata en cada ataque
#   COOLDOWN=15    segundos minimos entre dos muertes del mismo nodo
#   DELAY=10       segundos antes del primer ataque
#   ONLY=          solo mata servicios que empiecen con esto (ej. stopwords)
#   EXCLUDE=       no mata los que empiecen con esto (lista separada por comas)
#   LEADER_EVERY=0 cada cuantos ataques mata al monitor lider (0: nunca)
#   TIMEOUT=7200   segundos maximos esperando a los clientes: si se pasa los corta y la comparacion falla
#   KILL_CLIENT=   nombre de un cliente a matar a mitad de la corrida, para probar el ClientDisconnect.
#                  No se compara su output (esta incompleto a proposito): lo que se prueba es que los
#                  demas terminen bien igual y que los nodos borren el estado del muerto
#   KILL_AFTER=30  segundos antes de matarlo, contados desde que levanto todo
#   PYTHON=python3
#
# Sale con el codigo de compare.py: 0 si todos los resultados coinciden.

set -u
cd "$(dirname "$0")/.."

CHAOS=${CHAOS:-1}
INTERVAL=${INTERVAL:-5}
COUNT=${COUNT:-1}
COOLDOWN=${COOLDOWN:-15}
DELAY=${DELAY:-10}
ONLY=${ONLY:-}
EXCLUDE=${EXCLUDE:-}
LEADER_EVERY=${LEADER_EVERY:-0}
TIMEOUT=${TIMEOUT:-7200}
KILL_CLIENT=${KILL_CLIENT:-}
KILL_AFTER=${KILL_AFTER:-30}
PYTHON=${PYTHON:-python3}

LOG_DIR="logs/$(date +%Y-%m-%d_%H-%M-%S)"
mkdir -p "$LOG_DIR"
chaos_pid=""
watchdog_pid=""
killer_pid=""
logs_pid=""

step() { printf '\n==> %s\n' "$*"; }

# espera de a 1s y no con un solo sleep largo: si se mata al subshell que lo llama, el sleep sigue
# vivo huerfano (ej. 2hs con el TIMEOUT) y deja abierta la salida, colgando un `run_test.sh | tail`
wait_secs() { for ((i = 0; i < $1; i++)); do sleep 1; done; }

stop_chaos() {
	if [ -n "$chaos_pid" ]; then
		kill "$chaos_pid" 2>/dev/null
		wait "$chaos_pid" 2>/dev/null
		chaos_pid=""
	fi
}
trap 'stop_chaos; [ -n "$watchdog_pid" ] && kill "$watchdog_pid" 2>/dev/null; [ -n "$killer_pid" ] && kill "$killer_pid" 2>/dev/null; [ -n "$logs_pid" ] && kill "$logs_pid" 2>/dev/null; exit 130' INT TERM

# paso 1) se genera solo si hace falta

# si no existe el archivo o si nodes se modifico despues del compose
if [ ! -f docker-compose.yaml ] || [ nodes.yaml -nt docker-compose.yaml ]; then
	step "nodes.yaml cambio, regenero docker-compose.yaml"
	make compose || exit 1
fi

# expected sale de input/ y es lento (baja las imagenes de q2): se regenera solo si falta
# el de algun cliente o si cambio algun archivo de su input
need_expected=0
for dir in input/client_*; do
	client=$(basename "$dir") #clientX
	ref="expected/$client/q1.csv"
	#si no existe o si cambiaron los inputs desp de generar el exepcted
	if [ ! -f "$ref" ] || [ -n "$(find "$dir" -type f -newer "$ref" | head -1)" ]; then
		need_expected=1
	fi
done
if [ "$need_expected" = 1 ]; then
	step "input/ cambio, regenero expected/ (tarda)"
	make expected || exit 1
fi

# paso 2) compose build y compose up

step "levanto todo de cero"
# --remove-orphans baja tambien los que ya no estan en el compose
# (si se bajaron replicas en nodes.yaml)
docker compose down --volumes --remove-orphans > /dev/null 2>&1
rm -rf output/client_*  # borra los resultados de corridas viejas
# la salida del build va al log, se muestra una parte en la terminal si falla
if ! docker compose build > "$LOG_DIR/build.log" 2>&1; then
	tail -30 "$LOG_DIR/build.log"
	exit 1
fi
# la salida del up va al log, se muestra una parte en la terminal si falla
if ! docker compose up --remove-orphans --detach > "$LOG_DIR/up.log" 2>&1; then
	tail -30 "$LOG_DIR/up.log"
	exit 1
fi
#se imprime la hora (desp se usa para comparar tiempos)
start=$(date +%s)
# los logs se guardan mientras corre: cuando un monitor relanza un nodo crea un contenedor nuevo y los
# del viejo se pierden. Por eso --follow: imprime lo que hay y se queda esperando. Cada vez que un servicio loggea
# algo nuevo, lo imprime.
docker compose logs --follow --no-color > "$LOG_DIR/all.log" 2>&1 &
logs_pid=$!

# paso 3) chaos monkey

if [ "$CHAOS" = 1 ]; then #si esta la flag activada
  #imprime la configuracion
	step "chaos monkey: uno cada ${INTERVAL}s (de a $COUNT), cooldown ${COOLDOWN}s, arranca en ${DELAY}s${ONLY:+, solo $ONLY}${EXCLUDE:+, sin $EXCLUDE}$([ "$LEADER_EVERY" -gt 0 ] && echo ", al lider cada $LEADER_EVERY")"
	# tee se usa para poder mandar la salida a los logs y al output de la terminal
	"$PYTHON" scripts/chaos_monkey.py --interval "$INTERVAL" --count "$COUNT" --cooldown "$COOLDOWN" \
		--delay "$DELAY" --only "$ONLY" --exclude "$EXCLUDE" --leader-every "$LEADER_EVERY" \
		> >(tee "$LOG_DIR/chaos.log") 2>&1 &
	chaos_pid=$! #guarda el pid para matarlo despues
fi

# paso 3b) muerte de un cliente a mitad de camino (ClientDisconnect)

if [ -n "$KILL_CLIENT" ]; then
	step "mato a $KILL_CLIENT en ${KILL_AFTER}s (no se compara su output)"
	(
		wait_secs "$KILL_AFTER"
		docker compose kill "$KILL_CLIENT" > /dev/null 2>&1 && echo "mate al cliente $KILL_CLIENT"
	) &
	killer_pid=$!
fi

# paso 4) espero a los clientes

step "espero a los clientes (maximo ${TIMEOUT}s)"
# si algo se cuelga no queda esperando para siempre: corta los clientes y sigue con los logs y el resumen
# corre en background
(
	wait_secs "$TIMEOUT"
	echo "TIMEOUT: los clientes no terminaron en ${TIMEOUT}s, los corto"
	docker compose kill $(docker compose config --services | grep '^client_') > /dev/null 2>&1
) &
watchdog_pid=$! #guarda su pid para matarlo
waiters=""
# subproceso por cada cliente, espera a q termine y luego imprime cuanto tardo
for c in $(docker compose config --services | grep '^client_'); do
	(
		docker compose wait "$c" > /dev/null
		t=$(( $(date +%s) - start ))
		echo "$c termino en $((t / 60))m $((t % 60))s"
	) &
	waiters="$waiters $!"
done
wait $waiters #espera a tdos
kill "$watchdog_pid" 2>/dev/null
watchdog_pid="" #lo vacia para que no le hagan un kill de nuevo al final (ctrlC)
# si todos los clientes terminaron antes del KILL_AFTER no hay a quien matar
if [ -n "$killer_pid" ]; then
	kill "$killer_pid" 2>/dev/null
	killer_pid=""
fi
elapsed=$(( $(date +%s) - start )) #tiempo total
stop_chaos #termina el chaos monkey

# 5) logs y resumen

sleep 1 # que lleguen las ultimas lineas
kill "$logs_pid" 2>/dev/null
logs_pid=""
# all.log tiene todo mezclado, con cada linea empezando con "servicio  |": se separa por servicio
for s in $(docker compose config --services); do
	grep -E "^$s +\|" "$LOG_DIR/all.log" > "$LOG_DIR/$s.log"
done

step "resumen por nodo"
# duplicados: mensajes que ya se habian procesado, reenviados por un nodo que se cayo y volvio
# recuperacion: segundos promedio desde que el chaos lo mato hasta que un monitor lo levanto
# (salen de las lineas "levanto a X (Ns despues)" que imprime el chaos monkey)
printf '%-20s %8s %10s %13s %10s %11s\n' nodo muertes revividos recuperacion snapshots duplicados
for s in $(docker compose config --services | grep -Ev '^(client_|rabbitmq$|gateway_)' | sort); do
	f="$LOG_DIR/$s.log"
	kills=$(grep -cE " mate a $s( \(lider\))?\$" "$LOG_DIR/chaos.log" 2>/dev/null)
	revived=$(cat "$LOG_DIR"/monitor_*.log | grep 'Node restarted' | grep -c "node=$s\$")
	recovery=$(grep " levanto a $s (" "$LOG_DIR/chaos.log" 2>/dev/null | sed -E 's/.*\(([0-9.]+)s despues\)/\1/' |
		awk '{sum += $1; n++} END {if (n) printf "%.1fs", sum / n; else print "-"}')
	snapshots=$(grep -c 'Snapshot loaded' "$f")
	duplicates=$(grep -ci 'duplicate' "$f")
	printf '%-20s %8s %10s %13s %10s %11s\n' "$s" "${kills:-0}" "$revived" "$recovery" "$snapshots" "$duplicates"
done
elections=$(cat "$LOG_DIR"/monitor_*.log | grep -c 'Leader down, starting election')
echo
echo "elecciones de lider (monitor): $elections"
if [ "$CHAOS" = 1 ]; then
	# promedio y maximo de todas las recuperaciones, con el nodo que mas tardo
	grep ' levanto a .* despues)' "$LOG_DIR/chaos.log" | sed -E 's/.* levanto a ([^ ]+) \(([0-9.]+)s despues\)/\2 \1/' |
		awk '{sum += $1; n++; if ($1 > max) {max = $1; node = $2}}
			END {if (n) printf "recuperacion: promedio %.1fs, maxima %.1fs (%s)\n", sum / n, max, node}'
fi
echo "tiempo total: $((elapsed / 60))m $((elapsed % 60))s"
echo "logs en $LOG_DIR"

# 6) comparacion contra lo esperado

step "comparo contra expected/"
"$PYTHON" scripts/compare.py --ignore "$KILL_CLIENT" | tee "$LOG_DIR/compare.log"
#compare.py sale con 0 si todo coincide y con 1 si algo falla
#PIPESTATUS es un array de bash con el código de salida de cada comando del
# último pipe: [0] es el primero (compare.py) y [1] el segundo (tee).
status=${PIPESTATUS[0]}
if [ "$status" -ne 0 ] && [ "$CHAOS" = 1 ]; then
	  echo "la comparacion fallo. Posible causa si es en q2 (una fila con/sin imagen): Wikimedia rechazo o no respondio una descarga (429, timeout), mas probable con chaos porque se reintentan descargas. Repetir la corrida antes de investigar"
fi
exit "$status"
