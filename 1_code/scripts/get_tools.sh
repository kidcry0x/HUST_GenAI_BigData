#!/usr/bin/env bash
# Download the Kubernetes CLI tools of phase 2 as portable binaries into .tools/bin (gitignored):
# no installer, no admin rights, nothing written outside the project folder.
# Every file is checked against the checksum its project publishes.
#
#   bash scripts/get_tools.sh          # Windows (Git Bash); linux/darwin amd64 also work
#   source .tools/env.sh               # PATH + KUBECONFIG + Helm dirs inside .tools/
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TOOLS="${TOOLS_DIR:-$ROOT/.tools}"
KIND=v0.33.0
KUBECTL=v1.37.0
HELM=v4.3.3
KUBECONFORM=v0.8.0
ROLLOUTS=v1.11.0

case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) OS=windows; EXE=.exe ;;
  Linux) OS=linux; EXE="" ;;
  Darwin) OS=darwin; EXE="" ;;
  *) echo "unsupported OS" >&2; exit 1 ;;
esac
ARCH=amd64
mkdir -p "$TOOLS/bin" "$TOOLS/dl"
cd "$TOOLS/dl"

fetch() { curl -fsSL --retry 3 -o "$2" "$1"; }
verify() {  # verify FILE EXPECTED_SHA256
  local got; got="$(sha256sum "$1" | cut -d' ' -f1)"
  [[ "$got" == "$2" ]] || { echo "checksum mismatch for $1" >&2; exit 1; }
  echo "  ok  $1"
}

echo "kind $KIND"
fetch "https://github.com/kubernetes-sigs/kind/releases/download/$KIND/kind-$OS-$ARCH" "kind$EXE"
fetch "https://github.com/kubernetes-sigs/kind/releases/download/$KIND/kind-$OS-$ARCH.sha256sum" kind.sha256sum
verify "kind$EXE" "$(cut -d' ' -f1 kind.sha256sum)"

echo "kubectl $KUBECTL"
fetch "https://dl.k8s.io/release/$KUBECTL/bin/$OS/$ARCH/kubectl$EXE" "kubectl$EXE"
fetch "https://dl.k8s.io/release/$KUBECTL/bin/$OS/$ARCH/kubectl$EXE.sha256" kubectl.sha256
verify "kubectl$EXE" "$(tr -d ' \n' < kubectl.sha256)"

echo "helm $HELM"
if [[ "$OS" == windows ]]; then HARCH="helm-$HELM-$OS-$ARCH.zip"; else HARCH="helm-$HELM-$OS-$ARCH.tar.gz"; fi
fetch "https://get.helm.sh/$HARCH" "$HARCH"
fetch "https://get.helm.sh/$HARCH.sha256sum" helm.sha256sum
verify "$HARCH" "$(cut -d' ' -f1 helm.sha256sum)"
rm -rf helm && mkdir helm
if [[ "$OS" == windows ]]; then unzip -oq "$HARCH" -d helm; else tar -xzf "$HARCH" -C helm; fi

echo "kubeconform $KUBECONFORM"
if [[ "$OS" == windows ]]; then KARCH="kubeconform-$OS-$ARCH.zip"; else KARCH="kubeconform-$OS-$ARCH.tar.gz"; fi
fetch "https://github.com/yannh/kubeconform/releases/download/$KUBECONFORM/$KARCH" "$KARCH"
fetch "https://github.com/yannh/kubeconform/releases/download/$KUBECONFORM/CHECKSUMS" kubeconform.CHECKSUMS
verify "$KARCH" "$(grep " $KARCH\$" kubeconform.CHECKSUMS | cut -d' ' -f1)"
rm -rf kubeconform && mkdir kubeconform
if [[ "$OS" == windows ]]; then unzip -oq "$KARCH" -d kubeconform; else tar -xzf "$KARCH" -C kubeconform; fi

echo "kubectl-argo-rollouts $ROLLOUTS"
fetch "https://github.com/argoproj/argo-rollouts/releases/download/$ROLLOUTS/kubectl-argo-rollouts-$OS-$ARCH" "kubectl-argo-rollouts$EXE"
fetch "https://github.com/argoproj/argo-rollouts/releases/download/$ROLLOUTS/argo-rollouts-checksums.txt" rollouts.checksums
verify "kubectl-argo-rollouts$EXE" "$(grep " kubectl-argo-rollouts-$OS-$ARCH\$" rollouts.checksums | cut -d' ' -f1)"

cp "kind$EXE" "kubectl$EXE" "kubectl-argo-rollouts$EXE" "$TOOLS/bin/"
cp "helm/$OS-$ARCH/helm$EXE" "kubeconform/kubeconform$EXE" "$TOOLS/bin/"
chmod +x "$TOOLS/bin/"*

cat > "$TOOLS/env.sh" <<'ENV'
# Portable Kubernetes tools of the project (no install on C:): source this file in Git Bash.
#   source .tools/env.sh
_TOOLS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PATH="$_TOOLS/bin:$PATH"
export KUBECONFIG="$_TOOLS/kube/config"        # kind writes the cluster credentials here
export HELM_CACHE_HOME="$_TOOLS/helm/cache"
export HELM_CONFIG_HOME="$_TOOLS/helm/config"
export HELM_DATA_HOME="$_TOOLS/helm/data"
export MSYS2_ARG_CONV_EXCL="${MSYS2_ARG_CONV_EXCL:-/opt/}"
mkdir -p "$_TOOLS/kube" "$HELM_CACHE_HOME" "$HELM_CONFIG_HOME" "$HELM_DATA_HOME"
ENV

# shellcheck disable=SC1091
source "$TOOLS/env.sh"
echo
kind version; kubectl version --client 2>/dev/null | head -1; helm version --short
kubeconform -v; kubectl-argo-rollouts version --short 2>/dev/null | head -1
echo "Done. In every new shell: source .tools/env.sh"
