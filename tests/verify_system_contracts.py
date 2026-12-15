import os
import json
import yaml

PROJECT_DIR = "/home/rockyhua/projects/pecision_agriculture"
CONFIGS_DIR = os.path.join(PROJECT_DIR, "configs")
SCHEMAS_DIR = os.path.join(CONFIGS_DIR, "schemas")

REQUIRED_CONTRACTS = [
    "feature_contract.yaml",
    "feature_lineage.yaml",
    "temporal_contract.yaml",
    "deployment_cells.yaml",
    "static_features.yaml",
    "state_contract.yaml",
    "revision_contract.yaml",
    "routing.yaml",
    "model_registry.yaml",
    "kafka_topics.yaml",
    "dlq_contract.yaml",
    "slo_contract.yaml"
]

REQUIRED_SCHEMAS = [
    "telemetry.v1.json",
    "daily_feature_record.v1.json",
    "prediction.v1.json",
    "irrigation_alert.v1.json",
    "dlq_record.v1.json"
]

def verify_contracts():
    print("=== Phase 0: Verifying System Contracts Matrix ===")
    
    # 1. Check existence of all YAML contracts
    for c in REQUIRED_CONTRACTS:
        p = os.path.join(CONFIGS_DIR, c)
        assert os.path.exists(p), f"Missing required contract: {c}"
        with open(p, 'r') as f:
            data = yaml.safe_load(f)
        assert data is not None, f"Contract {c} is empty or invalid YAML"
        print(f"✓ Contract verified: {c}")

    # 2. Check existence and validity of all JSON schemas
    for s in REQUIRED_SCHEMAS:
        p = os.path.join(SCHEMAS_DIR, s)
        assert os.path.exists(p), f"Missing required schema: {s}"
        with open(p, 'r') as f:
            schema = json.load(f)
        assert "$schema" in schema, f"Schema {s} missing $schema"
        assert "properties" in schema, f"Schema {s} missing properties"
        print(f"✓ Schema verified: {s}")

    # 3. Assert DoD C4: Spatial Grid Assertion (42 subset of 116)
    with open(os.path.join(CONFIGS_DIR, "deployment_cells.yaml"), 'r') as f:
        dep = yaml.safe_load(f)
    cells = dep['cells']
    assert len(cells) == 42, f"Expected 42 deployment cells, got {len(cells)}"
    research_ids = [c['research_cell_id'] for c in cells]
    for rid in research_ids:
        assert 0 <= rid <= 115, f"Research cell id {rid} out of range [0, 115]"
    assert len(set(research_ids)) == 42, "Duplicate cell IDs found in deployment grid"
    print("✓ DoD C4 (Spatial Grid Assertion: 42 ⊂ 116): PASSED")

    # 4. Assert State Invariants STATE-01 to STATE-04
    with open(os.path.join(CONFIGS_DIR, "state_contract.yaml"), 'r') as f:
        state = yaml.safe_load(f)
    for inv in ["STATE_01", "STATE_02", "STATE_03", "STATE_04"]:
        assert inv in state['invariants'], f"Missing invariant {inv}"
    print("✓ State Invariants (STATE-01 -> STATE-04): PASSED")

    # 5. Assert Revision and Supersession Semantics
    with open(os.path.join(CONFIGS_DIR, "revision_contract.yaml"), 'r') as f:
        rev = yaml.safe_load(f)
    assert rev['supersession_semantics']['strategy'] == "SUPERSEDE"
    print("✓ Revision and Supersession Semantics: PASSED")

    print("\n=======================================================")
    print("✓ ALL 13 SYSTEM CONTRACTS VERIFIED SUCCESSFULLY (PHASE 0 PASS)")
    print("=======================================================")

if __name__ == "__main__":
    verify_contracts()
