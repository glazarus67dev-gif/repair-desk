# repair-desk Lambda handlers

The `lambda/` and `lambda-2/` directories contain the intake and worker packages respectively. Each contains the same handler module. The root copy is used by the local tests. Configure the application delivery source so each function receives its corresponding directory.

Python 3.12+, using the boto3 SDK included in the AWS Lambda Python runtime.

- API Gateway HTTP API routes POST requests to `repair_desk.intake`.
- SQS event source routes messages to `repair_desk.process`.
- Intake environment variables are `TABLE_NAME`, `BUCKET_ID`, and `QUEUE_URL`.
- Worker environment variables are `TABLE_NAME` and `BUCKET_ID`.
- DynamoDB partition key is the string `id`.
- Intake needs S3 PutObject on photos/*, DynamoDB PutItem/GetItem, SQS SendMessage and KMS access for encrypted writes. Worker needs S3 GetObject only, DynamoDB GetItem/UpdateItem, SQS consumer permissions and KMS Decrypt.
- Configure queue redrive after 3 receives, DLQ retention 604800 seconds, and a visibility timeout suitable for the worker. Set S3 lifecycle expiration to 90 days.
- Configure CloudWatch alarms to notify an SNS subscription. Supply and confirm the intended notification destination.

POST JSON with `description`, `location`, and `photo_base64` (JPEG or PNG, maximum 3 MiB). An optional UUID `Idempotency-Key` header reserves a request ID. Reuse with identical content retries safely; different content returns 409. If a write or enqueue fails, retry with the same key. A durable outbox or DynamoDB Streams is recommended before production use to recover abandoned pending requests.

This is a dev starter. The endpoint is public and accepts anonymous submissions. Add throttling, abuse controls, full image validation and an appropriate tenant authentication and privacy policy before exposing it to real tenants. The worker reads the object without modifying it. The application does not configure infrastructure or subscribe alert recipients.
