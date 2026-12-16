"""Set up completed reviews for tests starting part-way through the journey."""

from flask import session
from flask_wtf.csrf import generate_csrf


def reviewed_check(client, request_id):
    app = client.application
    with client.session_transaction() as saved, app.app_context(), app.test_request_context():
        token = generate_csrf()
        saved["csrf_token"] = session["csrf_token"]
        saved["reviewed_check"] = [request_id]
    return {"csrf_token": token}


def post_transform(client, request_id, **fields):
    return client.post(
        f"/datamanager/add-data/{request_id}",
        data={
            **reviewed_check(client, request_id),
            **(fields or {"use_saved": "true"}),
        },
    )


def reviewed_comparison(client, request_id):
    with client.session_transaction() as saved:
        saved["reviewed_comparison"] = [request_id]
