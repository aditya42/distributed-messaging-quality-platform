LAB_PORT ?= 8092
STARTUP_TIMEOUT ?= 240
export LAB_PORT
BASE_URL ?= http://127.0.0.1:$(LAB_PORT)
export PACT_DO_NOT_TRACK=true

.PHONY: up demo smoke logs down test verify verify-compose evidence report
up:
	docker compose up -d --build --wait --wait-timeout $(STARTUP_TIMEOUT) app
	@echo "Dashboard $(BASE_URL)"

demo: up
	$(MAKE) smoke

smoke:
	python3 scripts/smoke.py "$(BASE_URL)" --output target/smoke-order.json

logs:
	docker compose logs --tail 100 -f app

down:
	docker compose down

test:
	mvn -B -ntp clean test

verify:
	python3 scripts/evidence.py --run testcontainers

verify-compose:
	python3 scripts/evidence.py --run compose

evidence:
	python3 scripts/evidence.py

report:
	allure serve target/allure-results
