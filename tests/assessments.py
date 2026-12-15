"""Completed assessments for tests beginning at the confirmation form."""

from application.blueprints.datamanager.controllers.request_meta import (
    record_source_flow,
)


def completed(request_id, collection="tree", branch=None):
    return {
        "id": request_id,
        "type": "add_data",
        "status": "COMPLETE",
        "params": {"collection": collection, "github_branch": branch},
        "response": {"data": {}},
    }


def enrolled(request_id):
    record_source_flow(request_id, "add_data")
    return completed(request_id)
