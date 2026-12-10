#!/usr/bin/env bash
# Prepares the Iceberg REST catalog of docker/compose.yml (Lakekeeper) for the tests: accepts its terms and
# creates the warehouse "skein" in MinIO's bucket, handing out temporary credentials (STS) for its tables.
# Safe to run again.
#
#   docker compose -f docker/compose.yml up -d catalog && docker/catalog.sh
#
# Attach it with:
#   ATTACH 'skein' AS lake (TYPE ICEBERG, URI 'http://127.0.0.1:8181/catalog', AUTHORIZATION_TYPE 'none');
set -uo pipefail
CATALOG="${CATALOG_URL:-http://127.0.0.1:8181}"

for _ in $(seq 1 60); do
	curl -s -o /dev/null "$CATALOG/management/v1/info" && break
	sleep 1
done
curl -s -o /dev/null "$CATALOG/management/v1/info" || { echo "no catalog at $CATALOG" >&2; exit 2; }

# 204 the first time, 4xx once it is done
curl -s -o /dev/null -X POST "$CATALOG/management/v1/bootstrap" -H 'Content-Type: application/json' \
	-d '{"accept-terms-of-use": true}'

if curl -s "$CATALOG/management/v1/warehouse" | grep -q '"name":"skein"'; then
	echo "warehouse skein exists"
	exit 0
fi
# 127.0.0.1:9000 is MinIO for the catalog (which shares its network namespace) and for clients on the host
# MinIO makes its bucket a moment after it starts: the catalog, which writes into it to check the storage, is asked
# again while it is not there
for _ in $(seq 1 30); do
	status="$(curl -s -o /dev/stderr -w '%{http_code}' -X POST "$CATALOG/management/v1/warehouse" \
		-H 'Content-Type: application/json' -d '{
  "warehouse-name": "skein",
  "project-id": "00000000-0000-0000-0000-000000000000",
  "storage-profile": {
    "type": "s3", "bucket": "lake", "key-prefix": "catalog", "endpoint": "http://127.0.0.1:9000",
    "region": "us-east-1", "path-style-access": true, "flavor": "s3-compat", "sts-enabled": true
  },
  "storage-credential": {
    "type": "s3", "credential-type": "access-key",
    "aws-access-key-id": "'"${S3_KEY:-skein}"'", "aws-secret-access-key": "'"${S3_SECRET:-skein-secret}"'"
  }
}' 2> /tmp/wh.err)"
	case "$status" in 2*) break ;; esac
	grep -q 'bucket does not exist' /tmp/wh.err || break
	sleep 2
done
cat /tmp/wh.err
case "$status" in 2*) ;; *) false ;; esac || { echo "could not create the warehouse (HTTP $status)" >&2; exit 2; }
echo "warehouse skein created"
