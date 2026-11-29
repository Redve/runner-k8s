#!/usr/bin/env bash
# Offline runner registration helper.
#
#   hack/runner-credentials.sh <secret-file>
#
# Creates <secret-file> with a new 40 hex character runner secret if it does
# not exist (mode 0600), then prints the runner UUID derived from it. Register
# the runner on the Forgejo host with:
#
#   forgejo forgejo-cli actions register --name <name> --secret-file <secret-file>
#
# and give the chart forgejo.uuid=<printed UUID> plus a Secret holding the
# secret file's content as `token`:
#
#   kubectl create secret generic forgejo-runner-token --from-file=token=<secret-file>
#
# forgejo-runner derives the UUID the same way: the first 16 characters of the
# secret, taken as bytes, formatted as a UUID.
set -euo pipefail
file=${1:?usage: $0 <secret-file>}
if [[ ! -s "$file" ]]; then
  (umask 077; openssl rand -hex 20 | tr -d '\n' > "$file")
fi
secret=$(tr -d '\n' < "$file")
[[ "$secret" =~ ^[0-9a-f]{40}$ ]] || { echo "$file must contain 40 lowercase hex characters" >&2; exit 1; }
hex=$(printf '%s' "${secret:0:16}" | od -An -tx1 | tr -d ' \n')
echo "${hex:0:8}-${hex:8:4}-${hex:12:4}-${hex:16:4}-${hex:20:12}"
