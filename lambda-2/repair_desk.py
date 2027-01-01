"""AWS Lambda handlers for repair-desk. Runtime: Python 3.12+."""
import base64
import binascii
import hashlib
import json
import logging
import os
import time
import uuid

LOG = logging.getLogger(__name__)
LOG.setLevel(logging.INFO)
MAX_PHOTO = 3 * 1024 * 1024
MAX_TEXT = 2000


def client(service):
    import boto3
    return boto3.client(service)


def response(status, payload):
    return {"statusCode": status, "headers": {"content-type": "application/json"},
            "body": json.dumps(payload)}


def parse_request(event):
    body = event.get("body") or ""
    if event.get("isBase64Encoded"):
        body = base64.b64decode(body, validate=True).decode("utf-8")
    data = json.loads(body)
    if not isinstance(data, dict):
        raise ValueError("Expected a JSON object")
    description = data.get("description")
    location = data.get("location")
    if not isinstance(description, str) or not 1 <= len(description.strip()) <= MAX_TEXT:
        raise ValueError("description must contain 1–2000 characters")
    if not isinstance(location, str) or not 1 <= len(location.strip()) <= 200:
        raise ValueError("location must contain 1–200 characters")
    encoded = data.get("photo_base64")
    if not isinstance(encoded, str) or len(encoded) > ((MAX_PHOTO + 2) // 3) * 4:
        raise ValueError("photo must be base64 encoded and at most 3 MiB")
    photo = base64.b64decode(encoded, validate=True)
    if not photo or len(photo) > MAX_PHOTO:
        raise ValueError("photo must be at most 3 MiB")
    if photo.startswith(b"\xff\xd8\xff"):
        mime, extension = "image/jpeg", "jpg"
    elif photo.startswith(b"\x89PNG\r\n\x1a\n"):
        mime, extension = "image/png", "png"
    else:
        raise ValueError("only JPEG and PNG photos are accepted")
    return description.strip(), location.strip(), photo, mime, extension


def intake(event, context):
    method = ((event.get("requestContext") or {}).get("http") or {}).get("method")
    if method and method != "POST":
        return response(405, {"error": "Use POST"})
    try:
        description, location, photo, mime, extension = parse_request(event)
        headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
        supplied = headers.get("idempotency-key")
        request_id = str(uuid.UUID(supplied)) if supplied else str(uuid.uuid4())
    except (ValueError, TypeError, UnicodeError, binascii.Error, AttributeError):
        return response(400, {"error": "Invalid request, photo or idempotency key"})
    bucket, table, queue = (os.environ[k] for k in ("BUCKET_ID", "TABLE_NAME", "QUEUE_URL"))
    key = f"photos/{request_id}.{extension}"
    digest = hashlib.sha256(photo).hexdigest()
    payload_hash = hashlib.sha256(json.dumps(
        [description, location, digest, mime], separators=(",", ":")).encode()).hexdigest()
    try:
        s3, db, sqs = client("s3"), client("dynamodb"), client("sqs")
        item = {"id": {"S": request_id}, "description": {"S": description},
                "location": {"S": location}, "photo_key": {"S": key},
                "payload_hash": {"S": payload_hash}, "status": {"S": "pending"},
                "created_at": {"N": str(int(time.time()))}}
        try:
            db.put_item(TableName=table, Item=item, ConditionExpression="attribute_not_exists(id)")
        except Exception as exc:
            if getattr(exc, "response", {}).get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise
            existing = db.get_item(TableName=table, Key={"id": {"S": request_id}},
                                   ConsistentRead=True).get("Item", {})
            if existing.get("payload_hash", {}).get("S") != payload_hash:
                return response(409, {"error": "Idempotency key used for another request", "id": request_id})
            if existing.get("status", {}).get("S") == "received":
                return response(200, {"id": request_id, "status": "received"})
        try:
            s3.put_object(Bucket=bucket, Key=key, Body=photo, ContentType=mime,
                          Metadata={"sha256": digest}, IfNoneMatch="*")
        except Exception as exc:
            if getattr(exc, "response", {}).get("Error", {}).get("Code") not in ("PreconditionFailed", "412"):
                raise
        sqs.send_message(QueueUrl=queue, MessageBody=json.dumps({"id": request_id, "photo_key": key}))
        return response(202, {"id": request_id, "status": "pending"})
    except Exception as exc:
        LOG.error("Intake failed: %s", type(exc).__name__)
        return response(503, {"error": "Unable to accept request", "id": request_id})


def process(event, context):
    """Raise on any failure so SQS retries the batch and eventually redrives it."""
    table, bucket = os.environ["TABLE_NAME"], os.environ["BUCKET_ID"]
    db, s3 = client("dynamodb"), client("s3")
    failed = False
    for record in event.get("Records", []):
        try:
            message = json.loads(record["body"])
            request_id = str(uuid.UUID(message["id"]))
            key = message["photo_key"]
            if key not in (f"photos/{request_id}.jpg", f"photos/{request_id}.png"):
                raise ValueError("Invalid photo key")
            # Read-only access. Close the stream promptly.
            photo = s3.get_object(Bucket=bucket, Key=key)
            photo["Body"].close()
            try:
                db.update_item(TableName=table, Key={"id": {"S": request_id}},
                               UpdateExpression="SET #s = :received, processed_at = :now",
                               ConditionExpression="attribute_exists(id) AND #s = :pending",
                               ExpressionAttributeNames={"#s": "status"},
                               ExpressionAttributeValues={":received": {"S": "received"},
                                   ":pending": {"S": "pending"}, ":now": {"N": str(int(time.time()))}})
            except Exception as exc:
                if getattr(exc, "response", {}).get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                    raise
                # Check existence so missing requests go to the dead-letter queue.
                result = db.get_item(TableName=table, Key={"id": {"S": request_id}}, ConsistentRead=True)
                if not result.get("Item"):
                    raise ValueError("Request not found")
        except Exception as exc:
            LOG.error("Processing failed: %s", type(exc).__name__)
            failed = True
    if failed:
        raise RuntimeError("One or more messages failed")
    return {"ok": True}
