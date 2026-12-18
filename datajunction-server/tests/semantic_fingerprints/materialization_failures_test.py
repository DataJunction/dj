"""Incomplete materialization evidence must never become a usable receipt."""

import pytest

from datajunction_server.semantic_fingerprints.materialization import (
    MaterializationContract,
    MaterializationFingerprint,
    materialization_artifact_matches,
    materialization_contract,
)
from tests.semantic_fingerprints.materialization_test import (
    _contract_config,
    _semantic,
    _storage,
    _v3_contract_config,
)


@pytest.mark.parametrize(
    "value",
    [
        None,
        {},
        {"version": True, "planner_epoch": 1, "digest": "a" * 64},
        {"version": 1, "planner_epoch": False, "digest": "a" * 64},
        {"version": 1, "planner_epoch": "1", "digest": "a" * 64},
        {"version": 1, "planner_epoch": 1, "digest": 1},
        {"version": 1, "planner_epoch": 1, "digest": "z" * 64},
    ],
)
def test_malformed_storage_contract_is_unknown(value):
    assert MaterializationContract.from_value(value) is None


@pytest.mark.parametrize("field", ["version", "digest"])
def test_malformed_semantic_fingerprint_is_unknown(field):
    manifest = MaterializationFingerprint(_semantic("same"), _storage()).to_dict()
    manifest["semantic"][field] = "invalid"
    assert MaterializationFingerprint.from_value(manifest) is None


def test_manifest_rejects_invalid_construction_and_mutated_semantics():
    semantic = _semantic("same")
    semantic.version = 1
    with pytest.raises(ValueError, match="semantic v2"):
        MaterializationFingerprint(semantic, _storage())
    semantic.version = 2
    with pytest.raises(ValueError, match="storage contract is unknown"):
        MaterializationFingerprint(
            semantic,
            MaterializationContract(version=0, planner_epoch=1, digest="a" * 64),
        )

    manifest = MaterializationFingerprint(semantic, _storage())
    semantic.version = 1
    with pytest.raises(ValueError, match="no longer current"):
        manifest.to_dict()


@pytest.mark.parametrize(
    "schema",
    [
        None,
        {},
        {"dataSchema": {}},
        {"dataSchema": {"granularitySpec": {}}},
    ],
)
def test_incomplete_generated_druid_schema_is_unknown(schema):
    config = _v3_contract_config().model_copy(update={"druid_spec": schema})
    assert materialization_contract(config) is None


@pytest.mark.parametrize("empty", ["stages", "columns"])
def test_missing_emitted_storage_shape_is_unknown(empty):
    config = _contract_config(["flag"])
    if empty == "stages":
        config.measures_materializations = []
        config.combiners = []
    else:
        config.measures_materializations[0].columns = []
    assert materialization_contract(config) is None


@pytest.mark.parametrize(
    "config, table",
    [
        ({"version": "v3", "druid_datasource": "cube"}, ""),
        ({"combiners": [None]}, "cube"),
        ({"combiners": [{}]}, "cube"),
        ({"combiners": [{"druid_spec": {"dataSchema": None}}]}, "cube"),
        ({"combiners": [{"druid_spec": {"dataSchema": {"dataSource": None}}}]}, "cube"),
    ],
)
def test_incomplete_artifact_identity_does_not_match(config, table):
    assert not materialization_artifact_matches(config, table)
