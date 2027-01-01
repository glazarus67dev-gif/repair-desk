import base64
import io
import json
import os
import unittest
from unittest.mock import patch, MagicMock
import repair_desk as app

PHOTO = b"\xff\xd8\xffexample"

def event(**overrides):
    data = {"description": "Leaking tap", "location": "Unit 12",
            "photo_base64": base64.b64encode(PHOTO).decode()}
    data.update(overrides)
    return {"body": json.dumps(data)}

class HandlerTests(unittest.TestCase):
    def test_validation(self):
        for e in (event(photo_base64="not base64!"), event(description=""), event(location="")):
            self.assertEqual(app.intake(e, None)["statusCode"], 400)

    @patch.dict(os.environ, {"BUCKET_ID":"bucket","TABLE_NAME":"table","QUEUE_URL":"queue"})
    @patch.object(app, "client")
    def test_intake(self, client):
        services = {s: MagicMock() for s in ("s3", "dynamodb", "sqs")}
        client.side_effect = services.__getitem__
        result = app.intake(event(), None)
        self.assertEqual(result["statusCode"], 202)
        services["s3"].put_object.assert_called_once()
        services["dynamodb"].put_item.assert_called_once()
        services["sqs"].send_message.assert_called_once()

    @patch.dict(os.environ, {"BUCKET_ID":"bucket","TABLE_NAME":"table","QUEUE_URL":"queue"})
    @patch.object(app, "client")
    def test_worker(self, client):
        services = {s: MagicMock() for s in ("s3", "dynamodb")}
        services["s3"].get_object.return_value = {"Body": io.BytesIO(PHOTO)}
        client.side_effect = services.__getitem__
        ident = "12345678-1234-4234-8234-123456789012"
        msg = json.dumps({"id":ident, "photo_key":f"photos/{ident}.jpg"})
        app.process({"Records":[{"body":msg}]}, None)
        services["dynamodb"].update_item.assert_called_once()
        services["s3"].put_object.assert_not_called()
        services["s3"].delete_object.assert_not_called()

    @patch.dict(os.environ, {"BUCKET_ID":"bucket","TABLE_NAME":"table"})
    @patch.object(app, "client")
    def test_bad_message_retries(self, client):
        with self.assertRaises(RuntimeError):
            app.process({"Records":[{"body":"invalid"}]}, None)

if __name__ == "__main__":
    unittest.main()
