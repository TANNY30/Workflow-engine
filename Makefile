.PHONY: help run-and-deploy run-local test-all deploy-all open-gcp-ui teardown-gcp server-test sdk-test demo-test chaos-test benchmark tf-validate

help:
	@echo "Chronos Durable Workflow Engine — Commands"
	@echo "  make run-and-deploy  Run local demo, full 7-stage test suite, and deploy to GCP"
	@echo "  make run-local       Run local server, workers, and sample Ledger + A2A workflows"
	@echo "  make test-all        Run complete test suite (Kotlin, Python SDK, Demos, Chaos, Benchmarks, Terraform)"
	@echo "  make deploy-all      Build, push, and deploy all GCP resources via Cloud Build + Terraform"
	@echo "  make open-gcp-ui     Push updated Interactive UI to GCP, start Cloud Run proxy, and open in Chrome"
	@echo "  make teardown-gcp    Destroy all Terraform-managed GCP resources to stop cloud billing"
	@echo "  make server-test     Run Kotlin server unit & integration tests"
	@echo "  make sdk-test        Run Python SDK & deterministic replay tests"
	@echo "  make demo-test       Run Ledger Saga & A2A Multi-Agent demo tests"
	@echo "  make chaos-test      Run worker & server SIGKILL chaos engineering tests"
	@echo "  make benchmark       Run WPS, p99 latency, and crash recovery benchmarks"
	@echo "  make tf-validate     Validate Terraform configuration"

run-and-deploy:
	./scripts/run_and_deploy.sh

run-local:
	./scripts/run_and_deploy.sh --local-only

open-gcp-ui:
	./scripts/open_gcp_ui.sh

teardown-gcp:
	./scripts/teardown_gcp.sh

test-all:
	./scripts/test_all.sh

deploy-all:
	./scripts/deploy_all.sh

server-test:
	./scripts/test_all.sh --only server

sdk-test:
	./scripts/test_all.sh --only sdk

demo-test:
	./scripts/test_all.sh --only demos

chaos-test:
	./scripts/test_all.sh --only chaos

benchmark:
	./scripts/test_all.sh --only benchmarks

tf-validate:
	./scripts/test_all.sh --only terraform
