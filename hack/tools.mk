# SPDX-FileCopyrightText: Contributors to the Gardener project
#
# SPDX-License-Identifier: Apache-2.0

SYSTEM_NAME   := $(shell uname -s | tr '[:upper:]' '[:lower:]')
SYSTEM_ARCH   := $(shell uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')

TOOLS_DIR     := hack/tools
TOOLS_BIN_DIR := $(TOOLS_DIR)/bin

export TOOLS_BIN_DIR := $(TOOLS_BIN_DIR)
export PATH          := $(abspath $(TOOLS_BIN_DIR)):$(PATH)

# Tool Binaries
GOSEC             := $(TOOLS_BIN_DIR)/gosec
GINKGO            := $(TOOLS_BIN_DIR)/ginkgo
HELM              := $(TOOLS_BIN_DIR)/helm
KIND              := $(TOOLS_BIN_DIR)/kind
KUBECTL           := $(TOOLS_BIN_DIR)/kubectl
GOIMPORTS         := $(TOOLS_BIN_DIR)/goimports
GOIMPORTS_REVISER := $(TOOLS_BIN_DIR)/goimports-reviser
GO_ADD_LICENSE    := $(TOOLS_BIN_DIR)/addlicense
GOLANGCI_LINT     := $(TOOLS_BIN_DIR)/golangci-lint

# Tool Versions
# renovate: datasource=github-releases depName=securego/gosec
GOSEC_VERSION             ?= v2.22.2
# renovate: datasource=github-releases depName=helm/helm
HELM_VERSION              ?= v3.17.2
# renovate: datasource=github-releases depName=kubernetes-sigs/kind
KIND_VERSION              ?= v0.27.0
# renovate: datasource=github-releases depName=kubernetes/kubernetes
KUBECTL_VERSION           ?= v1.32.3
# renovate: datasource=go depName=github.com/incu6us/goimports-reviser/v3
GOIMPORTS_REVISER_VERSION ?= v3.9.1
# renovate: datasource=go depName=github.com/google/addlicense
GO_ADD_LICENSE_VERSION    ?= v1.1.1
# renovate: datasource=go depName=github.com/golangci/golangci-lint/v2
GOLANGCI_LINT_VERSION     ?= v2.8.0
GOIMPORTS_VERSION         ?= $(call version_gomod,golang.org/x/tools)

version_gomod = $(shell go list -f '{{ .Version }}' -m $(1))

# Use this "function" to add the version file as a prerequisite for the tool target: e.g.
#   $(HELM): $(call tool_version_file,$(HELM),$(HELM_VERSION))
tool_version_file = $(TOOLS_BIN_DIR)/.version_$(subst $(TOOLS_BIN_DIR)/,,$(1))_$(2)

# This target cleans up any previous version files for the given tool and creates the given version file.
# This way, we can generically determine, which version was installed without calling each and every binary explicitly.
$(TOOLS_BIN_DIR)/.version_%:
	@version_file=$@; rm -f $${version_file%_*}*
	@mkdir -p $(TOOLS_BIN_DIR)
	@touch $@

.PHONY: clean-tools-bin
clean-tools-bin:
	rm $(TOOLS_BIN_DIR)/*

#########################################
# Tools                                 #
#########################################

$(GOSEC): $(call tool_version_file,$(GOSEC),$(GOSEC_VERSION))
	@GOSEC_VERSION=$(GOSEC_VERSION) $(TOOLS_DIR)/install-gosec.sh
	
$(GINKGO): go.mod
	go build -o $(GINKGO) github.com/onsi/ginkgo/v2/ginkgo

$(KUBECTL): $(call tool_version_file,$(KUBECTL),$(KUBECTL_VERSION))
	curl -fLo $(KUBECTL) --retry 5 --retry-delay 5 https://dl.k8s.io/release/$(KUBECTL_VERSION)/bin/$(SYSTEM_NAME)/$(SYSTEM_ARCH)/kubectl
	chmod +x $(KUBECTL)

$(HELM): $(call tool_version_file,$(HELM),$(HELM_VERSION))
	curl -sSfL https://raw.githubusercontent.com/helm/helm/master/scripts/get-helm-3 | HELM_INSTALL_DIR=$(TOOLS_BIN_DIR) USE_SUDO=false bash -s -- --version $(HELM_VERSION)

$(KIND): $(call tool_version_file,$(KIND),$(KIND_VERSION))
	curl -fLo $(KIND) --retry 5 --retry-delay 5 https://kind.sigs.k8s.io/dl/$(KIND_VERSION)/kind-$(SYSTEM_NAME)-$(SYSTEM_ARCH)
	chmod +x $(KIND)

$(GOIMPORTS): go.mod $(call tool_version_file,$(GOIMPORTS),$(GOIMPORTS_VERSION))
	GOBIN=$(abspath $(TOOLS_BIN_DIR)) go install golang.org/x/tools/cmd/goimports@$(GOIMPORTS_VERSION)

$(GOIMPORTS_REVISER): $(call tool_version_file,$(GOIMPORTS_REVISER),$(GOIMPORTS_REVISER_VERSION))
	GOBIN=$(abspath $(TOOLS_BIN_DIR)) go install github.com/incu6us/goimports-reviser/v3@$(GOIMPORTS_REVISER_VERSION)

$(GO_ADD_LICENSE): $(call tool_version_file,$(GO_ADD_LICENSE),$(GO_ADD_LICENSE_VERSION))
	GOBIN=$(abspath $(TOOLS_BIN_DIR)) go install github.com/google/addlicense@$(GO_ADD_LICENSE_VERSION)

$(GOLANGCI_LINT): $(call tool_version_file,$(GOLANGCI_LINT),$(GOLANGCI_LINT_VERSION))
	# CGO_ENABLED has to be set to 1 in order for golangci-lint to be able to load plugins
	# see https://github.com/golangci/golangci-lint/issues/1276
	GOBIN=$(abspath $(TOOLS_BIN_DIR)) CGO_ENABLED=1 go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
