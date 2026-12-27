# First deployment on k3s

Deploy a prebuilt nginx image on one k3s node, wait for HTTP readiness, and read
its status and logs. Run the server on a machine that can reach both the k3s
API and the Pod network. Use a disposable cluster for this walkthrough. The
procedure was verified on k3s `v1.35.10+k3s1`.

You need Go 1.25 or newer, Make, OpenSSL, and `kubectl`. Use a kubeconfig whose
current context selects the test cluster. The node needs access to Docker Hub
to pull the image. The kubeconfig must allow creating and deleting the demo
namespace, creating, reading, watching, and deleting Pods, and reading their logs.

## Build and initialize the server

Run from the root of the Chmura checkout. The commands create a temporary state
directory, a private administrator token file, and a short-lived TLS certificate
for `127.0.0.1`. Keep the state directory path for the client terminal.

```bash
make build
umask 077
DEMO_DIR=$(mktemp -d)
printf '%s\n' "$DEMO_DIR"
openssl rand -hex 32 > "$DEMO_DIR/admin.token"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
  -subj '/CN=127.0.0.1' -addext 'subjectAltName=IP:127.0.0.1' \
  -keyout "$DEMO_DIR/server.key" -out "$DEMO_DIR/server.crt"

./bin/chmura-server init --state "$DEMO_DIR/state.db" --admin demo \
  --admin-token-file "$DEMO_DIR/admin.token" --idempotency-key init-demo

./bin/chmura-server serve --profile dev --listen 127.0.0.1:7443 \
  --state "$DEMO_DIR/state.db" --tls-cert "$DEMO_DIR/server.crt" \
  --tls-key "$DEMO_DIR/server.key"
```

## Register the cluster, space, and project

After the server prints the listening address, open a second terminal in the
checkout. Set `DEMO_DIR` to the absolute path printed above.

```bash
DEMO_DIR=/absolute/path/to/the/demo-directory
export CHMURA_TOKEN="$(cat "$DEMO_DIR/admin.token")"
ENDPOINT=https://127.0.0.1:7443
CA_CERT="$DEMO_DIR/server.crt"

./bin/chmura cluster create home --endpoint "$ENDPOINT" --ca-cert "$CA_CERT" \
  --idempotency-key register-home
SPACE_ID=$(./bin/chmura space create staging --cluster home \
  --endpoint "$ENDPOINT" --ca-cert "$CA_CERT" --idempotency-key register-staging)
PROJECT_ID=$(./bin/chmura project create "$SPACE_ID/smoke" \
  --endpoint "$ENDPOINT" --ca-cert "$CA_CERT" --idempotency-key register-smoke)
printf 'Space ID: %s\nProject ID: %s\n' "$SPACE_ID" "$PROJECT_ID"
```

## Configure deployment on the node

Use `kubectl --kubeconfig /absolute/path/to/k3s.yaml get nodes` to find the node
name. Create the demo namespace in that cluster:

```bash
kubectl --kubeconfig /absolute/path/to/k3s.yaml create namespace chmura-demo
```

Save the following as `deploy.json` inside `DEMO_DIR`. Substitute the IDs
printed above, the kubeconfig's absolute path, and the node name.

```json
{
  "space-id": "sp_example",
  "project-id": "prj_example",
  "kubeconfig": "/absolute/path/to/k3s.yaml",
  "namespace": "chmura-demo",
  "node": "node-a",
  "cpu-milli": 100,
  "memory-bytes": 67108864
}
```

In the server terminal, press Ctrl+C and restart with the same state and TLS
files. The deployment worker handles the project selected in `deploy.json`.

```bash
./bin/chmura-server serve --profile dev --listen 127.0.0.1:7443 \
  --state "$DEMO_DIR/state.db" --tls-cert "$DEMO_DIR/server.crt" \
  --tls-key "$DEMO_DIR/server.key" --deploy-config "$DEMO_DIR/deploy.json"
```

## Deploy and observe

Save this manifest as `chmura.yaml` inside `DEMO_DIR`. The name matches the
registered project. The image digest fixes the image used for this test.

```yaml
version: 1
name: smoke
applications:
  web:
    source:
      image: docker.io/library/nginx@sha256:5616878291a2eed594aee8db4dade5878cf7edcb475e59193904b198d9b830de
    ports:
      http: {number: 80, protocol: http}
    health:
      check:
        http: {port: http, path: /}
```

After the server prints its listening address, run in the client terminal:

```bash
TARGET="$SPACE_ID/$PROJECT_ID"
./bin/chmura deploy "$TARGET" --endpoint "$ENDPOINT" --ca-cert "$CA_CERT" \
  --file "$DEMO_DIR/chmura.yaml"
./bin/chmura status "$TARGET" --endpoint "$ENDPOINT" --ca-cert "$CA_CERT"
./bin/chmura logs "$TARGET" --endpoint "$ENDPOINT" --ca-cert "$CA_CERT"
```

A successful deploy exits `0`. The status shows `succeeded` and
`First readiness recorded: yes`. The logs include an HTTP `GET /` with status
`200` from the readiness check.

When finished, stop the server with Ctrl+C and delete the `chmura-demo`
namespace you created. Remove the temporary state directory and unset
`CHMURA_TOKEN` in the client terminal.
