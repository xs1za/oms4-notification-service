from pathlib import Path

import yaml

SPEC_PATH = Path(__file__).resolve().parents[1] / "api" / "openapi.yaml"
PUBLIC_PATH = "/v1/notifications/email"
OPS_PREFIX = "/v1/notifications/problem-events"
OPS_ACTION_SUFFIXES = {"reprocess", "ignore", "manual-review", "dlq"}
CHANNELS_PREFIX = "/v1/notification-channels"
SETTINGS_PATH = "/v1/notification-settings"
WEBHOOK_PATH = "/v1/webhooks/telegram"
OFFER_LINK_PATH = "/v1/offer-links/{token}"
EXPECTED_PATHS = {
    PUBLIC_PATH,
    OPS_PREFIX,
    f"{OPS_PREFIX}/{{problemEventId}}",
    *{f"{OPS_PREFIX}/{{problemEventId}}/{action}" for action in OPS_ACTION_SUFFIXES},
    CHANNELS_PREFIX,
    f"{CHANNELS_PREFIX}/preferred",
    f"{CHANNELS_PREFIX}/telegram/link",
    f"{CHANNELS_PREFIX}/telegram/link/{{link_id}}/confirm",
    f"{CHANNELS_PREFIX}/telegram",
    SETTINGS_PATH,
    WEBHOOK_PATH,
    OFFER_LINK_PATH,
    f"{OFFER_LINK_PATH}/confirm",
}


def load_spec() -> dict:
    return yaml.safe_load(SPEC_PATH.read_text(encoding="utf-8"))


def operations(spec: dict) -> list[tuple[str, str, dict]]:
    result = []
    for path, path_item in spec["paths"].items():
        for method, operation in path_item.items():
            if method in {"get", "post", "put", "patch", "delete"}:
                result.append((method, path, operation))
    return result


def refs(value) -> list[str]:
    found = []
    if isinstance(value, dict):
        if isinstance(value.get("$ref"), str):
            found.append(value["$ref"])
        for child in value.values():
            found.extend(refs(child))
    elif isinstance(value, list):
        for child in value:
            found.extend(refs(child))
    return found


def test_openapi_version_and_owner():
    spec = load_spec()
    assert spec["openapi"] == "3.1.0"
    assert spec["info"]["x-oms-owner"] == "OMS4"


def test_paths_use_notifications_families_only():
    spec = load_spec()
    assert set(spec["paths"]) == EXPECTED_PATHS
    assert not any(path.startswith("/admin") for path in spec["paths"])
    assert "/v1/problem-events" not in spec["paths"]
    assert "/v1/notifications/admin/problem-events" not in spec["paths"]


def test_operation_ids_are_unique_and_oms4_prefixed():
    spec = load_spec()
    operation_ids = [operation["operationId"] for _, _, operation in operations(spec)]
    assert len(operation_ids) == len(set(operation_ids))
    assert all(operation_id.startswith("oms4") for operation_id in operation_ids)


def test_public_operation_metadata_and_security():
    spec = load_spec()
    operation = spec["paths"][PUBLIC_PATH]["post"]
    assert operation["x-oms-owner"] == "OMS4"
    assert operation["x-oms-api-family"] == "notifications"
    assert operation["x-oms-plane"] == "public"
    assert operation["security"] == [{"bearerAuth": []}]
    assert "401" in operation["responses"]
    assert "200" in operation["responses"]


def test_ops_operations_metadata_security_and_roles():
    spec = load_spec()
    for method, path, operation in operations(spec):
        if not path.startswith(OPS_PREFIX):
            continue
        with_prefix = f"{method.upper()} {path}"
        assert operation["x-oms-owner"] == "OMS4", with_prefix
        assert (
            operation["x-oms-api-family"] == "notification_problem_events"
        ), with_prefix
        assert operation["x-oms-plane"] == "ops", with_prefix
        assert operation["security"] == [{"bearerAuth": []}], with_prefix
        assert operation["x-oms-operator-roles"] == [
            "manager",
            "supervisor",
            "administrator",
        ], with_prefix
        assert {"401", "403", "500", "503"}.issubset(
            operation["responses"]
        ), with_prefix


def test_notification_channel_operations_metadata_and_security():
    spec = load_spec()
    matched = 0
    for method, path, operation in operations(spec):
        if not path.startswith(CHANNELS_PREFIX):
            continue
        matched += 1
        with_prefix = f"{method.upper()} {path}"
        assert operation["x-oms-owner"] == "OMS4", with_prefix
        assert operation["x-oms-api-family"] == "notification_channels", with_prefix
        assert operation["x-oms-plane"] == "public", with_prefix
        assert operation["security"] == [{"bearerAuth": []}], with_prefix
        assert {"401", "403", "500", "503"}.issubset(operation["responses"]), with_prefix
    assert matched == 5


def test_notification_settings_operations_metadata_security_and_roles():
    spec = load_spec()
    path_item = spec["paths"][SETTINGS_PATH]
    assert set(path_item) == {"get", "patch"}

    get_operation = path_item["get"]
    assert get_operation["operationId"] == "oms4ListNotificationSettings"
    assert get_operation["tags"] == ["notification_settings"]
    assert get_operation["x-oms-owner"] == "OMS4"
    assert get_operation["x-oms-api-family"] == "notification_settings"
    assert get_operation["x-oms-plane"] == "ops"
    assert get_operation["x-oms-operator-roles"] == [
        "manager",
        "supervisor",
        "administrator",
    ]
    assert get_operation["security"] == [{"bearerAuth": []}]
    assert get_operation["responses"]["200"]["content"]["application/json"][
        "schema"
    ] == {"$ref": "#/components/schemas/NotificationSettingsResponse"}
    assert {"401", "403", "500", "503"}.issubset(get_operation["responses"])

    patch_operation = path_item["patch"]
    assert patch_operation["operationId"] == "oms4PatchNotificationSettings"
    assert patch_operation["tags"] == ["notification_settings"]
    assert patch_operation["x-oms-owner"] == "OMS4"
    assert patch_operation["x-oms-api-family"] == "notification_settings"
    assert patch_operation["x-oms-plane"] == "ops"
    assert patch_operation["x-oms-operator-roles"] == ["administrator"]
    assert patch_operation["security"] == [{"bearerAuth": []}]
    assert patch_operation["requestBody"]["required"] is True
    assert patch_operation["requestBody"]["content"]["application/json"][
        "schema"
    ] == {"$ref": "#/components/schemas/NotificationSettingsPatch"}
    assert patch_operation["responses"]["200"]["content"]["application/json"][
        "schema"
    ] == {"$ref": "#/components/schemas/NotificationSettingsResponse"}
    assert {"401", "403", "422", "500", "503"}.issubset(
        patch_operation["responses"]
    )


def test_notification_settings_schemas_keep_secrets_masked():
    schemas = load_spec()["components"]["schemas"]
    assert schemas["NotificationSettingsPatch"]["minProperties"] == 1
    editable = schemas["NotificationSettingEditable"]
    assert editable["required"] == [
        "key",
        "value",
        "default_value",
        "type",
        "editable",
        "source",
        "apply_mode",
        "apply_comment",
        "constraints",
        "updated_at",
        "updated_by",
    ]
    secret = schemas["NotificationSettingSecret"]
    assert secret["properties"]["value"] == {"type": "null"}
    assert set(secret["properties"]) == {
        "key",
        "value",
        "configured",
        "type",
        "editable",
        "apply_mode",
        "apply_comment",
    }
    assert schemas["NotificationSettingItem"]["oneOf"] == [
        {"$ref": "#/components/schemas/NotificationSettingEditable"},
        {"$ref": "#/components/schemas/NotificationSettingReadOnly"},
        {"$ref": "#/components/schemas/NotificationSettingSecret"},
    ]


def test_telegram_webhook_operation_metadata():
    spec = load_spec()
    operation = spec["paths"][WEBHOOK_PATH]["post"]
    assert operation["x-oms-owner"] == "OMS4"
    assert operation["x-oms-api-family"] == "telegram_webhook"
    assert operation["x-oms-plane"] == "public"
    assert operation["security"] == []
    assert {"200", "400", "401", "405", "500"}.issubset(operation["responses"])
    assert operation["parameters"] == [
        {"$ref": "#/components/parameters/TelegramWebhookSecret"}
    ]


def test_offer_link_operations_are_anonymous_and_documented():
    spec = load_spec()
    follow = spec["paths"][OFFER_LINK_PATH]["get"]
    confirm = spec["paths"][f"{OFFER_LINK_PATH}/confirm"]["post"]
    for operation in (follow, confirm):
        assert operation["x-oms-owner"] == "OMS4"
        assert operation["x-oms-api-family"] == "offer_links"
        assert operation["x-oms-plane"] == "public"
        assert operation["security"] == []
    assert "302" in follow["responses"]
    assert "404" in follow["responses"]
    assert "429" in follow["responses"]
    assert "404" in confirm["responses"]
    assert confirm["responses"]["200"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/OfferLinkConfirmResponse"
    }


def test_problem_event_list_filters_and_cursor():
    spec = load_spec()
    operation = spec["paths"][OPS_PREFIX]["get"]
    parameters = {
        parameter.get("$ref", "").rsplit("/", 1)[-1] or parameter.get("name")
        for parameter in operation["parameters"]
    }
    assert {
        "StatusFilter",
        "ErrorCodeFilter",
        "ErrorTypeFilter",
        "ShiftIdFilter",
        "EventTypeFilter",
        "UpdatedSinceFilter",
        "Limit",
        "Cursor",
    }.issubset(parameters)
    assert operation["responses"]["200"]["headers"]["X-Next-Cursor"] == {
        "$ref": "#/components/headers/XNextCursor"
    }
    assert spec["components"]["parameters"]["Cursor"]["name"] == "cursor"
    assert spec["components"]["parameters"]["Limit"]["schema"]["maximum"] == 200


def test_action_operations_have_required_comment_body():
    spec = load_spec()
    for action in OPS_ACTION_SUFFIXES:
        operation = spec["paths"][f"{OPS_PREFIX}/{{problemEventId}}/{action}"]["post"]
        assert operation["requestBody"] == {
            "$ref": "#/components/requestBodies/ManualProblemEventActionBody"
        }
        action_body = spec["components"]["requestBodies"][
            "ManualProblemEventActionBody"
        ]
        assert action_body["required"] is True
        assert operation["responses"]["200"]["content"]["application/json"][
            "schema"
        ] == {"$ref": "#/components/schemas/ProblemEventSummary"}
        assert {"404", "409", "422"}.issubset(operation["responses"])


def test_all_references_are_local_and_resolvable():
    spec = load_spec()
    for ref in refs(spec):
        assert ref.startswith("#/"), ref
        target = spec
        for part in ref.removeprefix("#/").split("/"):
            target = target[part]


def test_bearer_security_scheme_is_declared():
    spec = load_spec()
    scheme = spec["components"]["securitySchemes"]["bearerAuth"]
    assert scheme["type"] == "http"
    assert scheme["scheme"] == "bearer"
    assert scheme["bearerFormat"] == "JWT"
