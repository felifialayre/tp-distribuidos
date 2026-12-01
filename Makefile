up:
	docker compose up --build --remove-orphans --detach
	docker compose logs --follow
.PHONY: up

down:
	docker compose stop -t 5
	docker compose down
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

# corre todo de cero, espera a que terminen los clientes y compara output/ contra expected/
test:
	docker compose down
	docker compose up --build --remove-orphans --detach
	@start=$$(date +%s); \
	for c in $$(docker compose config --services | grep '^client_'); do \
		( docker compose wait $$c > /dev/null; t=$$(( $$(date +%s) - start )); \
		  echo "$$c termino en $$((t / 60))m $$((t % 60))s" ) & \
	done; \
	wait; \
	elapsed=$$(( $$(date +%s) - start )); \
	echo "Tiempo total: $$((elapsed / 60))m $$((elapsed % 60))s"; \
	for d in output/client_*; do \
		last=0; \
		for q in q1 q2 q3 q4 q5; do \
			[ -f $$d/$$q.csv ] || continue; \
			m=$$(stat -f %m $$d/$$q.csv 2>/dev/null || stat -c %Y $$d/$$q.csv); \
			[ $$m -gt $$last ] && last=$$m; \
		done; \
		[ $$last -gt 0 ] || continue; \
		t=$$(( last - start )); \
		echo "$$(basename $$d) ultimo resultado en $$((t / 60))m $$((t % 60))s"; \
	done
	$(PYTHON) scripts/compare.py
.PHONY: test

# mata contenedores al azar (ver scripts/chaos_monkey.py)
chaos:
	$(PYTHON) scripts/chaos_monkey.py $(ARGS)
.PHONY: chaos

# make test con el chaos monkey matando nodos mientras corre, y compara con expected.
# ARGS va al chaos monkey, ej: make test-chaos ARGS="--only sorter --interval 3"
test-chaos:
	@$(PYTHON) scripts/chaos_monkey.py --delay 10 --interval 4 $(ARGS) & chaos=$$!; \
	$(MAKE) test; status=$$?; \
	kill $$chaos 2>/dev/null; \
	if [ $$status -ne 0 ]; then \
		echo "si solo falla q2 por una fila con/sin imagen suele ser Wikimedia (429, timeout): repetir antes de investigar"; \
	fi; \
	exit $$status
.PHONY: test-chaos
