import json
import struct

import pytest

from stand_common.asset_glb import validate_glb


def _model():
    binary = struct.pack("<9f3H", 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 1, 2)
    document = {
        "asset": {"version": "2.0"},
        "buffers": [{"byteLength": len(binary)}],
        "bufferViews": [
            {"buffer": 0, "byteOffset": 0, "byteLength": 36},
            {"buffer": 0, "byteOffset": 36, "byteLength": 6},
        ],
        "accessors": [
            {"bufferView": 0, "componentType": 5126, "count": 3, "type": "VEC3"},
            {"bufferView": 1, "componentType": 5123, "count": 3, "type": "SCALAR"},
        ],
        "meshes": [{"primitives": [{"attributes": {"POSITION": 0}, "indices": 1}]}],
        "nodes": [{"mesh": 0}],
        "scenes": [{"nodes": [0]}],
        "scene": 0,
    }
    return document, binary


def _glb(document, binary):
    encoded = json.dumps(document, separators=(",", ":")).encode()
    encoded += b" " * (-len(encoded) % 4)
    binary += b"\x00" * (-len(binary) % 4)
    length = 12 + 8 + len(encoded) + 8 + len(binary)
    return (struct.pack("<4sII", b"glTF", 2, length)
            + struct.pack("<I4s", len(encoded), b"JSON") + encoded
            + struct.pack("<I4s", len(binary), b"BIN\x00") + binary)


def test_accepts_self_contained_static_triangle_model():
    document, binary = _model()
    validate_glb(_glb(document, binary))


def _textured_model(image):
    document, binary = _model()
    binary += b"\x00" * (-len(binary) % 4)
    document["bufferViews"].append({"buffer": 0, "byteOffset": len(binary), "byteLength": len(image)})
    binary += image
    document["buffers"][0]["byteLength"] = len(binary)
    document["images"] = [{"bufferView": 2, "mimeType": "image/png"}]
    document["textures"] = [{"source": 0}]
    document["materials"] = [{"pbrMetallicRoughness": {"baseColorTexture": {"index": 0}}}]
    document["meshes"][0]["primitives"][0]["material"] = 0
    return document, binary


@pytest.mark.parametrize("padded", [False, True])
def test_accepts_embedded_png_with_exporter_alignment_padding(padded):
    from tests.test_game_prizes import _png
    from stand_common.prizes import validate_png
    image = _png()
    if padded:
        image += b"\x00" * (-len(image) % 4)
        with pytest.raises(ValueError):
            validate_png(image)
    document, binary = _textured_model(image)
    validate_glb(_glb(document, binary))


@pytest.mark.parametrize("suffix", [b"\x00" * 4, b"\x00" * 6, b"script", b"\x01\x00"])
def test_alignment_support_does_not_accept_other_trailing_image_data(suffix):
    from tests.test_game_prizes import _png
    document, binary = _textured_model(_png() + suffix)
    with pytest.raises(ValueError):
        validate_glb(_glb(document, binary))


def _animated_model():
    document, binary = _model()
    binary += b"\x00\x00" + struct.pack("<2f6f", 0, 1, 0, 0, 0, 1, 0, 0)
    document["buffers"][0]["byteLength"] = len(binary)
    document["bufferViews"] += [
        {"buffer": 0, "byteOffset": 44, "byteLength": 8},
        {"buffer": 0, "byteOffset": 52, "byteLength": 24},
    ]
    document["accessors"] += [
        {"bufferView": 2, "componentType": 5126, "count": 2, "type": "SCALAR"},
        {"bufferView": 3, "componentType": 5126, "count": 2, "type": "VEC3"},
    ]
    document["animations"] = [{
        "samplers": [{"input": 2, "output": 3}],
        "channels": [{"sampler": 0, "target": {"node": 0, "path": "translation"}}],
    }]
    return document, binary


def test_accepts_supported_animation_and_material_extension():
    document, binary = _animated_model()
    document["extensionsUsed"] = ["KHR_materials_clearcoat"]
    document["materials"] = [{"extensions": {"KHR_materials_clearcoat": {"clearcoatFactor": 1}}}]
    validate_glb(_glb(document, binary))


@pytest.mark.parametrize("change", ["target", "output", "time", "nonfinite", "extension_shape"])
def test_rejects_invalid_animation_or_material_extension(change):
    document, binary = _animated_model()
    if change == "target":
        document["animations"][0]["channels"][0]["target"]["node"] = 1
    elif change == "output":
        document["animations"][0]["samplers"][0]["output"] = 2
    elif change == "time":
        binary = binary[:44] + struct.pack("<2f", 1, 0) + binary[52:]
    elif change == "nonfinite":
        binary = binary[:52] + struct.pack("<f", float("nan")) + binary[56:]
    else:
        document["materials"] = [{"extensions": {"KHR_materials_clearcoat": []}}]
    with pytest.raises(ValueError):
        validate_glb(_glb(document, binary))


@pytest.mark.parametrize("change", [
    "external", "extension", "animation", "buffer_bounds", "accessor_bounds",
    "bad_accessor_type", "bad_index", "cycle", "bad_scene", "nonfinite",
    "empty_model", "too_many_instances", "invalid_binary", "bad_material",
    "bad_material_texture", "bad_node_transform",
])
def test_rejects_invalid_or_unsafe_models(change):
    document, binary = _model()
    if change == "external":
        document["buffers"][0]["uri"] = "https://example.invalid/model.bin"
    elif change == "extension":
        document["extensionsUsed"] = ["KHR_draco_mesh_compression"]
    elif change == "animation":
        document["animations"] = [{"channels": []}]
    elif change == "buffer_bounds":
        document["bufferViews"][0]["byteLength"] = 100
    elif change == "accessor_bounds":
        document["accessors"][0]["count"] = 30
    elif change == "bad_accessor_type":
        document["accessors"][0]["componentType"] = []
    elif change == "bad_index":
        binary = binary[:36] + struct.pack("<3H", 0, 1, 3)
    elif change == "cycle":
        document["nodes"] = [{"children": [1]}, {"children": [0], "mesh": 0}]
        document["scenes"][0]["nodes"] = [0]
    elif change == "bad_scene":
        document["scenes"][0]["nodes"] = [[]]
    elif change == "nonfinite":
        binary = struct.pack("<f", float("nan")) + binary[4:]
    elif change == "empty_model":
        document["nodes"][0].pop("mesh")
    elif change == "too_many_instances":
        document["nodes"] = [{"mesh": 0} for _ in range(256)]
        document["scenes"][0]["nodes"] = list(range(256))
        document["meshes"][0]["primitives"] *= 64
    elif change == "bad_material":
        document["meshes"][0]["primitives"][0]["material"] = 2
    elif change == "bad_material_texture":
        document["materials"] = [{"pbrMetallicRoughness": {"baseColorTexture": {"index": 0}}}]
    elif change == "bad_node_transform":
        document["nodes"][0]["translation"] = [0, 0]
    else:
        binary = binary[:-5]
    with pytest.raises(ValueError):
        validate_glb(_glb(document, binary))
