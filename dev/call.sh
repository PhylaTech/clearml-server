#!/bin/sh
# usage: call.sh <service.endpoint> ['<json body>']
# Calls the apiserver started by api-up.sh with the credentials from env.sh and prints the JSON response.
. "$(dirname "$0")/env.sh"
dev_credentials || exit 1
URL="http://localhost:$CLEARML_DEV_PORT"
TOKEN=$(curl -s -u "$CLEARML_API_ACCESS_KEY:$CLEARML_API_SECRET_KEY" -X POST "$URL/auth.login" |
  sed 's/.*"token":"\([^"]*\)".*/\1/')
curl -s -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -X POST "$URL/$1" -d "${2:-{\}}"
