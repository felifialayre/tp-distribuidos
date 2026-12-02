up:
	docker compose up --build --remove-orphans --detach
	docker compose logs --follow
.PHONY: up

down:
	docker compose stop -t 5
	docker compose down --volumes
.PHONY: down

logs:
	docker compose logs
.PHONY: logs

# genera docker-compose.yaml con las replicas de cada nodo de nodes.yaml
compose:
	cd scripts/compose_generator && go run . ../../nodes.yaml ../../docker-compose.yaml
.PHONY: compose

PYTHON ?= python3

EXPECTED_PYTHON = .venv-test/bin/python

$(EXPECTED_PYTHON):
	python3 -m venv .venv-test
	.venv-test/bin/pip install -q -r scripts/requirements.txt

expected: $(EXPECTED_PYTHON)
	$(EXPECTED_PYTHON) scripts/expected.py
.PHONY: expected

# configuracion del chaos monkey para make test-chaos, ej: make test-chaos INTERVAL=3 COUNT=2 ONLY=stopwords
INTERVAL ?= 5    # segundos entre cada ataque del chaos monkey
COUNT ?= 1       # cuantos nodos mata en cada ataque
COOLDOWN ?= 15   # segundos minimos antes de volver a matar al mismo nodo (cuenta desde que se lo mato)
DELAY ?= 10      # segundos que espera antes del primer ataque, para que todo arranque
ONLY ?=          # solo mata servicios que empiecen con esto (ej. stopwords). Vacio: todos
EXCLUDE ?=       # no mata los que empiecen con esto, separados por coma (ej. monitor,join_)
LEADER_EVERY ?= 0 # cada cuantos ataques mata al monitor lider (0: nunca)
TIMEOUT ?= 7200  # segundos maximos esperando a los clientes: si se pasa los corta y la comparacion falla
KILL_CLIENT ?=   # cliente a matar a mitad de la corrida para probar el ClientDisconnect (ej. client_0). Vacio: ninguno
KILL_AFTER ?= 30 # segundos antes de matarlo
TEST_ENV = PYTHON=$(PYTHON) INTERVAL=$(INTERVAL) COUNT=$(COUNT) COOLDOWN=$(COOLDOWN) DELAY=$(DELAY) ONLY=$(ONLY) EXCLUDE=$(EXCLUDE) LEADER_EVERY=$(LEADER_EVERY) TIMEOUT=$(TIMEOUT) KILL_CLIENT=$(KILL_CLIENT) KILL_AFTER=$(KILL_AFTER)

# corre todo de cero, espera a los clientes, muestra un resumen por nodo y compara output/ contra expected/.
# Regenera el compose y expected/ solo si hace falta. Los logs quedan en logs/<fecha-hora>/ (ver scripts/run_test.sh)
test:

	@CHAOS=0 $(TEST_ENV) scripts/run_test.sh
.PHONY: test

# lo mismo con el chaos monkey matando nodos mientras corre
test-chaos:
	@CHAOS=1 $(TEST_ENV) scripts/run_test.sh
.PHONY: test-chaos

# mata contenedores al azar sobre lo que ya esta corriendo (ver scripts/chaos_monkey.py)
chaos:
	$(PYTHON) scripts/chaos_monkey.py $(ARGS)
.PHONY: chaos
