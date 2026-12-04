#!/bin/sh
set -eu

cat <<EOF > /tmp/s3.json
{
  "identities": [
    {
      "name": "admin",
      "credentials": [
        {
          "accessKey": "${S3_ACCESS_KEY}",
          "secretKey": "${S3_SECRET_KEY}"
        }
      ],
      "actions": [
        "Admin",
        "Read",
        "Write",
        "List",
        "Tagging"
      ]
    }
  ]
}
EOF

exec weed server -ip.bind=0.0.0.0 -s3 -s3.port=8333 -s3.config=/tmp/s3.json -dir=/data
