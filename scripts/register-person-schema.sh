jq -Rs '{schema: .}' src/main/resources/avro-schemas/person.avsc | \
curl -X POST "http://localhost:8081/subjects/person-value/versions" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d @-