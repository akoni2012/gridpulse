# Additive M3 tasks. Existing tested M1 Compose and Makefile remain untouched.
PY ?= .venv/bin/python
RUN ?= runs/m3-acceptance
MVN ?= mvn
MAVEN_IMAGE ?= maven:3.9.9-eclipse-temurin-17
.PHONY: build build-docker test test-java test-python provision bootstrap submit archive views writer fixture-first verify recover fixture-after status cancel-j01 cancel-archive
build:
	cd flink-jobs/vertical-slice && $(MVN) -B -ntp clean package
build-docker:
	docker run --rm -v "$$(pwd)/flink-jobs/vertical-slice:/src" -v gridpulse-m3-maven:/root/.m2 -w /src $(MAVEN_IMAGE) mvn -B -ntp clean package
test-java:
	cd flink-jobs/vertical-slice && $(MVN) -B -ntp test
test-python:
	$(PY) -m unittest discover -s tests -p 'test_m3*.py' -v
test: test-java test-python
provision:
	$(PY) -m gridpulse_m3 provision
bootstrap:
	$(PY) -m gridpulse_m3 bootstrap --run-dir "$(RUN)"
submit:
	$(PY) -m gridpulse_m3 submit --run-dir "$(RUN)"
archive:
	$(PY) -m gridpulse_m3 archive
views:
	$(PY) -m gridpulse_m3 views
writer:
	$(PY) -m gridpulse_m3 writer --run-dir "$(RUN)"
fixture-first:
	$(PY) -m gridpulse_m3 fixture --run-dir "$(RUN)" --phase first
verify:
	$(PY) -m gridpulse_m3 verify --run-dir "$(RUN)"
recover:
	$(PY) -m gridpulse_m3 restart-taskmanager --run-dir "$(RUN)"
fixture-after:
	$(PY) -m gridpulse_m3 fixture --run-dir "$(RUN)" --phase after
status:
	$(PY) -m gridpulse_m3 status --run-dir "$(RUN)"
cancel-j01:
	$(PY) -m gridpulse_m3 cancel --run-dir "$(RUN)" --job j01
cancel-archive:
	$(PY) -m gridpulse_m3 cancel --run-dir "$(RUN)" --job archive
