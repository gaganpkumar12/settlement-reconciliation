SHELL := /bin/bash
.SHELLFLAGS := -o pipefail -c
MVN ?= ./mvnw
JAVA ?= java
JAR := target/settlement-reconciliation-1.0.0-SNAPSHOT.jar
RESULTS ?= results
PORTFOLIO ?= $(RESULTS)/seed-4217
ORDER ?= canonical
RUN ?= $(ORDER)
ORACLE ?= $(PORTFOLIO)/oracle.json
OFFERED ?= 100000
CELLS ?= demo
FAMILIES ?= 81
LANES ?= 8

-include .env
export SETTLEMENT_DATABASE_URL ?= jdbc:postgresql://127.0.0.1:5432/settlement
export SETTLEMENT_DATABASE_USER ?= settlement
export SETTLEMENT_DATABASE_PASSWORD ?= settlement-dev-database-password
export SETTLEMENT_WRITE_TOKEN ?= local-student-writer-only-2026
export SETTLEMENT_READ_TOKEN ?= local-student-finance-only-2026
export SETTLEMENT_REVIEW_TOKEN ?= local-student-review-only-2026
export SETTLEMENT_IMPORT_CHUNK ?= 500
export SETTLEMENT_KAFKA_BOOTSTRAP ?= 127.0.0.1:9092

.PHONY: build up down run migrate test test-db demo-tiny seed test-ingest test-matching test-publisher test-reporting         generate replay-100k demo-fault verify verify-projection bench bench-cell bench-fleet qualify-fleet         smoke-aws drill-restore verify-bundle
build:
	$(MVN) -B -ntp package -DskipTests
up:
	docker compose up -d --wait
	$(MAKE) migrate
	$(JAVA) -jar $(JAR) ops topic 6 1 1
down:
	docker compose down
run: build
	$(JAVA) -jar $(JAR)
migrate: build
	$(JAVA) -jar $(JAR) ops migrate
test:
	$(MVN) -B -ntp test
test-db:
	$(MVN) -B -ntp -Dtest=SettlementIT test
test-ingest:
	$(MVN) -B -ntp '-Dtest=SettlementIT#importRows_duplicateAndConflictHaveDifferentDisposition+corruptPartialImportBlocksWithoutStarvingNextManifest+staleCorruptionCannotBlockResumedImport+unreadableNewImportRemainsInvalid' test
test-matching:
	$(MVN) -B -ntp '-Dtest=SettlementIT#tinyLateArrivalAndRestatementKeepEveryCent+allocateConcurrentReceipts_preservesBankAndLegLimits+ambiguousAndAgedRowsKeepBookedCashUntilReviewed,RoutingIT,PermutationIT' test
test-publisher:
	$(MVN) -B -ntp '-Dtest=KafkaIT#republishAfterBrokerAck_keepsOneEconomicEffect+deathBeforeSendAndUnknownBrokerOutcomePreserveIdentity' test
test-reporting:
	$(MVN) -B -ntp '-Dtest=KafkaIT#replayAfterProjectionCommitKeepsNewestSnapshotAndArchivesPoison' test
demo-tiny: build
	$(JAVA) -jar $(JAR) tiny
seed: build
	$(JAVA) -jar $(JAR) ops seed
generate:
	python3 bench/generate.py "$(PORTFOLIO)" --lanes "$(LANES)"
replay-100k: build generate
	mkdir -p "$(RESULTS)"
	$(JAVA) -jar $(JAR) ops replay-lanes "$(PORTFOLIO)/$(ORDER)-lanes" "$(RUN)" | tee "$(RESULTS)/$(RUN)-replay.jsonl"
demo-fault: build
	mkdir -p "$(RESULTS)"
	python3 bench/fault.py "$(JAR)" | tee "$(RESULTS)/fault-proof.jsonl"
verify:
	mkdir -p "$(RESULTS)"
	python3 bench/verify.py "$(ORACLE)" --cells "$(CELLS)" --minimum-offered "$(OFFERED)" | tee "$(RESULTS)/verified.json"
verify-projection: build
	mkdir -p "$(RESULTS)"
	$(JAVA) -jar $(JAR) ops verify-projection | tee "$(RESULTS)/projection-proof.jsonl"
bench: bench-cell
bench-cell: build
	python3 bench/measure.py cell "$(JAR)" "$(RESULTS)/cell" --families "$(FAMILIES)"
bench-fleet: build
	python3 bench/measure.py fleet "$(JAR)" "$(RESULTS)/fleet" --families "$(FAMILIES)" --cells "$(LANES)"
qualify-fleet:
	python3 bench/qualify.py "$(WINDOWS)"
drill-restore: build
	bash runbooks/drill-restore.sh "$(JAR)" "$(RESULTS)/restore"
smoke-aws:
	bash infra/smoke.sh
verify-bundle:
	python3 bench/bundle.py "$(RESULTS)"

.PHONY: explain-settlement
explain-settlement:
	python3 -m unittest discover -s runbooks -p 'test_explain.py'
	python3 runbooks/explain.py
