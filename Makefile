# Build, exercise and verify the local orchestration engine.
SHELL := /bin/bash
.DEFAULT_GOAL := help
.PHONY: help up down demo status test unit generate sim compare vm rollout bench restart wake product lifecycle

help:
	@echo 'Start        make up | status | demo | down'
	@echo 'Explore      make sim | compare | vm | rollout | restart | bench | wake'
	@echo 'Verify       make unit | test | lifecycle | generate | product'

up down demo status rollout restart wake:
	@bash zarf/scripts/stack.sh $@

sim:
	@go run ./cmd/sim
compare:
	@go run ./cmd/sim -compare
vm:
	@go run ./cmd/vmsim
unit:
	@bash zarf/scripts/unit.sh
test: unit
	@bash zarf/scripts/stack.sh test
lifecycle:
	@bash zarf/scripts/lifecycle_test.sh
generate:
	@bash zarf/scripts/generate.sh
bench:
	@bash zarf/scripts/bench.sh $(ARGS)
product:
	@bash product/run-tests.sh
