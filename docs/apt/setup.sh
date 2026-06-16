#!/bin/sh
# Add quicmq apt repository
curl -fsSL https://awaiskhan404.github.io/quicmq/apt/gpg.key \
  | sudo gpg --dearmor -o /usr/share/keyrings/quicmq-archive-keyring.gpg

echo "deb [arch=$(dpkg --print-architecture) \
  signed-by=/usr/share/keyrings/quicmq-archive-keyring.gpg] \
  https://awaiskhan404.github.io/quicmq/apt stable main" \
  | sudo tee /etc/apt/sources.list.d/quicmq.list

sudo apt update
sudo apt install quicmq
