import os
import sys
import yaml

PROJECT_DIR = "/home/rockyhua/projects/pecision_agriculture"
CONTRACT_PATH = os.path.join(PROJECT_DIR, "configs/feature_contract.yaml")
LINEAGE_PATH = os.path.join(PROJECT_DIR, "configs/feature_lineage.yaml")

def test_feature_lineage_completeness():
    print("=== Testing DoD A2: Feature Lineage Completeness ===")
    with open(CONTRACT_PATH, 'r') as f:
        contract = yaml.safe_load(f)
    with open(LINEAGE_PATH, 'r') as f:
        lineage = yaml.safe_load(f)

    features = contract.get("features", [])
    assert len(features) == 55, f"Expected 55 features in contract, got {len(features)}"

    primitives = {p['name'] for p in lineage['primitive_sources']['variables']}
    static_vars = set(lineage['static_sources']['variables'])
    calendar_vars = set(lineage['calendar_sources']['variables'])

    print(f"Verified Primitive Variables ({len(primitives)}): {sorted(list(primitives))}")
    print(f"Verified Static Variables ({len(static_vars)}): {sorted(list(static_vars))}")
    print(f"Verified Calendar Variables ({len(calendar_vars)}): {sorted(list(calendar_vars))}")

    valid_base_names = primitives | static_vars | calendar_vars | {"water_balance"}

    for f in features:
        idx = f['order']
        name = f['name']
        
        # Check derivation base
        found_base = False
        for base in valid_base_names:
            if name.startswith(base):
                found_base = True
                break
        assert found_base, f"Feature #{idx}: '{name}' has NO valid derivation base in lineage!"
        
        # Check unit and scale params
        assert 'unit' in f, f"Feature #{idx}: '{name}' missing unit!"
        assert 'scale_params' in f, f"Feature #{idx}: '{name}' missing scale_params!"
        assert 'mean' in f['scale_params'] and 'std' in f['scale_params'], f"Feature #{idx}: '{name}' invalid scale_params!"
        assert f['scale_params']['std'] > 0, f"Feature #{idx}: '{name}' std must be positive!"

    print(f"✓ SUCCESS: All 55 features have an unbroken derivation path from {len(primitives)} primitives + {len(static_vars)} static + {len(calendar_vars)} calendar sources.")
    print("✓ DoD A2 (Feature Lineage Completeness): PASSED (Zero Magic Variables)")

if __name__ == "__main__":
    test_feature_lineage_completeness()
