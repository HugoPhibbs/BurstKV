#!/usr/bin/env bash
sudo chown -R vscode:vscode /home/node/.claude
sudo chown -R vscode:vscode /home/vscode/.config/gh

echo 'PS1="${PS1%\\\$ }\n\$ "' >> /home/vscode/.bashrc

sudo apt-get update
sudo apt-get install -y redis-server

go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2

# Install brew. See https://brew.sh/
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
echo >> /home/vscode/.bashrc
echo 'eval "$(/home/linuxbrew/.linuxbrew/bin/brew shellenv bash)"' >> /home/vscode/.bashrc
eval "$(/home/linuxbrew/.linuxbrew/bin/brew shellenv bash)"

# k9s
brew install derailed/k9s/k9s

# Helm, see https://helm.sh/docs/intro/install#from-script
curl -fsSL -o get_helm.sh https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-4
chmod 700 get_helm.sh
./get_helm.sh
rm get_helm.sh