# preset_manager.py
import json
import os

from app_logger import get_logger

PRESETS_DIR = os.path.join(os.path.expanduser("~"), "DIT_Projects", "presets")

def list_presets():
    os.makedirs(PRESETS_DIR, exist_ok=True)
    names = []
    for f in sorted(os.listdir(PRESETS_DIR)):
        if f.endswith(".json"):
            names.append(f[:-5])
    return names

def save_preset(name, data):
    os.makedirs(PRESETS_DIR, exist_ok=True)
    safe = "".join(c for c in name if c not in '\\/:*?"<>|!').strip()
    if not safe:
        raise ValueError("Invalid preset name")
    path = os.path.join(PRESETS_DIR, safe + ".json")
    with open(path, "w") as f:
        json.dump(data, f, indent=2)
    get_logger().info(f"Preset saved: {safe}")
    return safe

def load_preset(name):
    path = os.path.join(PRESETS_DIR, name + ".json")
    with open(path, "r") as f:
        return json.load(f)

def delete_preset(name):
    path = os.path.join(PRESETS_DIR, name + ".json")
    if os.path.exists(path):
        os.remove(path)
