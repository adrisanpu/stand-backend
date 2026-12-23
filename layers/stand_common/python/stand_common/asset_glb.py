"""Validation for self-contained glTF binary models."""
import json
import math
import struct

from stand_common.prizes import validate_png

MAX_GLB_BYTES = 20 * 1024 * 1024
MAX_TEXTURE_BYTES = 5 * 1024 * 1024
MAX_TEXTURE_DIMENSION = 2048
MAX_VERTICES = 150_000
MAX_TRIANGLES = 100_000
_COMPONENT_BYTES = {5120: 1, 5121: 1, 5122: 2, 5123: 2, 5125: 4, 5126: 4}
_ELEMENTS = {"SCALAR": 1, "VEC2": 2, "VEC3": 3, "VEC4": 4, "MAT4": 16}
_SUPPORTED_EXTENSIONS = {"KHR_materials_clearcoat"}


def _integer(value, minimum=0):
    return type(value) is int and value >= minimum


def _array(document, name, maximum):
    value = document.get(name, [])
    if not isinstance(value, list) or len(value) > maximum or any(not isinstance(item, dict) for item in value):
        raise ValueError(f"Invalid {name}")
    return value


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate GLB JSON key")
        result[key] = value
    return result


def _no_external_resources(value):
    if isinstance(value, dict):
        if "uri" in value:
            raise ValueError("External resources are not supported")
        extensions = value.get("extensions", {})
        if (not isinstance(extensions, dict) or set(extensions) - _SUPPORTED_EXTENSIONS
                or any(not isinstance(extension, dict) for extension in extensions.values())):
            raise ValueError("Unsupported extension")
        for item in value.values():
            _no_external_resources(item)
    elif isinstance(value, list):
        for item in value:
            _no_external_resources(item)
    elif isinstance(value, float) and not math.isfinite(value):
        raise ValueError("Non-finite JSON value")


def _jpeg_dimensions(data):
    if len(data) < 4 or data[:2] != b"\xff\xd8" or data[-2:] != b"\xff\xd9":
        raise ValueError("Invalid JPEG texture")
    offset = 2
    while offset + 4 <= len(data):
        if data[offset] != 0xff:
            raise ValueError("Invalid JPEG marker")
        while offset < len(data) and data[offset] == 0xff:
            offset += 1
        if offset >= len(data):
            break
        marker = data[offset]
        offset += 1
        if marker in (0xd8, 0xd9, 0x01) or 0xd0 <= marker <= 0xd7:
            continue
        if offset + 2 > len(data):
            break
        size = struct.unpack_from(">H", data, offset)[0]
        if size < 2 or offset + size > len(data):
            raise ValueError("Invalid JPEG segment")
        if marker in (0xc0, 0xc1, 0xc2):
            if size < 8:
                raise ValueError("Invalid JPEG frame")
            return struct.unpack_from(">HH", data, offset + 3)[::-1]
        if marker == 0xda:
            break
        offset += size
    raise ValueError("JPEG frame missing")


def _texture(data, mime):
    if not 0 < len(data) <= MAX_TEXTURE_BYTES:
        raise ValueError("Texture size exceeds limit")
    # Some glTF exporters include four-byte alignment padding in image views.
    if len(data) % 4 == 0:
        for _ in range(3):
            if not data.endswith(b"\x00"):
                break
            data = data[:-1]
    if mime == "image/png":
        if len(data) < 24 or data[:8] != b"\x89PNG\r\n\x1a\n" or data[12:16] != b"IHDR":
            raise ValueError("Invalid PNG texture")
        width, height = struct.unpack_from(">II", data, 16)
    elif mime == "image/jpeg":
        width, height = _jpeg_dimensions(data)
    else:
        raise ValueError("Unsupported texture format")
    if not 1 <= width <= MAX_TEXTURE_DIMENSION or not 1 <= height <= MAX_TEXTURE_DIMENSION:
        raise ValueError("Texture dimensions exceed limit")
    if mime == "image/png":
        validate_png(data)
    return width * height


def validate_glb(data):
    if not isinstance(data, bytes) or not 20 <= len(data) <= MAX_GLB_BYTES:
        raise ValueError("GLB size exceeds limit")
    magic, version, length = struct.unpack_from("<4sII", data)
    if magic != b"glTF" or version != 2 or length != len(data):
        raise ValueError("Invalid GLB header")
    offset = 12
    chunks = []
    while offset < length:
        if offset + 8 > length:
            raise ValueError("Invalid GLB chunk")
        size, kind = struct.unpack_from("<I4s", data, offset)
        offset += 8
        if size % 4 or offset + size > length:
            raise ValueError("Invalid GLB chunk size")
        chunks.append((kind, data[offset:offset + size]))
        offset += size
    if len(chunks) != 2 or chunks[0][0] != b"JSON" or chunks[1][0] != b"BIN\x00":
        raise ValueError("GLB requires a JSON and one binary chunk")
    if len(chunks[0][1]) > 2 * 1024 * 1024:
        raise ValueError("GLB JSON exceeds limit")
    try:
        document = json.loads(
            chunks[0][1].decode("utf-8"), object_pairs_hook=_pairs,
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError("Non-finite JSON value")),
        )
        _no_external_resources(document)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
        raise ValueError("Invalid GLB JSON") from exc
    if not isinstance(document, dict) or not isinstance(document.get("asset"), dict) or document["asset"].get("version") != "2.0":
        raise ValueError("Unsupported glTF version")
    for field in ("extensionsUsed", "extensionsRequired"):
        extensions = document.get(field, [])
        if not isinstance(extensions, list) or any(
            not isinstance(extension, str) or extension not in _SUPPORTED_EXTENSIONS for extension in extensions
        ):
            raise ValueError("Unsupported extension")
    if document.get("skins"):
        raise ValueError("Skinned models are not supported")
    binary = chunks[1][1]
    buffers = _array(document, "buffers", 1)
    if len(buffers) != 1 or not _integer(buffers[0].get("byteLength")):
        raise ValueError("Invalid GLB buffer")
    buffer_length = buffers[0]["byteLength"]
    if buffer_length > len(binary) or len(binary) - buffer_length > 3:
        raise ValueError("Invalid GLB binary length")
    views = _array(document, "bufferViews", 512)
    for view in views:
        start, size, stride = view.get("byteOffset", 0), view.get("byteLength"), view.get("byteStride")
        if (type(view.get("buffer")) is not int or view["buffer"] != 0 or not _integer(start) or not _integer(size, 1)
                or start + size > buffer_length
                or (stride is not None and (not _integer(stride, 4) or stride > 252 or stride % 4))):
            raise ValueError("Invalid buffer view")
    accessors = _array(document, "accessors", 512)
    for accessor in accessors:
        view_id = accessor.get("bufferView")
        count, start = accessor.get("count"), accessor.get("byteOffset", 0)
        component, kind = accessor.get("componentType"), accessor.get("type")
        if (not _integer(view_id) or view_id >= len(views) or not _integer(count, 1)
                or count > 300_000 or not _integer(start) or type(component) is not int
                or component not in _COMPONENT_BYTES or not isinstance(kind, str)
                or kind not in _ELEMENTS or "sparse" in accessor):
            raise ValueError("Invalid accessor")
        element_size = _COMPONENT_BYTES[component] * _ELEMENTS[kind]
        stride = views[view_id].get("byteStride", element_size)
        if ((views[view_id].get("byteOffset", 0) + start) % _COMPONENT_BYTES[component] or stride < element_size
                or start + (count - 1) * stride + element_size > views[view_id]["byteLength"]):
            raise ValueError("Accessor exceeds buffer view")
    images = _array(document, "images", 32)
    pixels = 0
    for image in images:
        view_id = image.get("bufferView")
        if not _integer(view_id) or view_id >= len(views):
            raise ValueError("Image must be embedded")
        view = views[view_id]
        start = view.get("byteOffset", 0)
        pixels += _texture(binary[start:start + view["byteLength"]], image.get("mimeType"))
        if pixels > 8_000_000:
            raise ValueError("Texture memory exceeds limit")
    samplers = _array(document, "samplers", 32)
    textures = _array(document, "textures", 32)
    for texture in textures:
        source = texture.get("source")
        sampler = texture.get("sampler")
        if (not _integer(source) or source >= len(images)
                or (sampler is not None and (not _integer(sampler) or sampler >= len(samplers)))):
            raise ValueError("Invalid texture")
    materials = _array(document, "materials", 64)
    for material in materials:
        pbr = material.get("pbrMetallicRoughness", {})
        clearcoat = material.get("extensions", {}).get("KHR_materials_clearcoat", {})
        if not isinstance(pbr, dict):
            raise ValueError("Invalid material")
        for owner, names in (
            (material, ("normalTexture", "occlusionTexture", "emissiveTexture")),
            (pbr, ("baseColorTexture", "metallicRoughnessTexture")),
            (clearcoat, ("clearcoatTexture", "clearcoatRoughnessTexture", "clearcoatNormalTexture")),
        ):
            for name in names:
                if name in owner:
                    info = owner[name]
                    if (not isinstance(info, dict) or not _integer(info.get("index"))
                            or info["index"] >= len(textures)):
                        raise ValueError("Invalid material texture")
    meshes = _array(document, "meshes", 64)
    mesh_costs = []
    primitive_count = 0
    unique_vertices = 0
    unique_triangles = 0
    if not meshes:
        raise ValueError("Model has no meshes")
    for mesh in meshes:
        triangles = 0
        vertices = 0
        primitives = mesh.get("primitives")
        if not isinstance(primitives, list) or not 1 <= len(primitives) <= 64:
            raise ValueError("Invalid primitives")
        for primitive in primitives:
            primitive_count += 1
            if primitive_count > 64:
                raise ValueError("Too many primitives")
            if not isinstance(primitive, dict) or primitive.get("mode", 4) != 4 or primitive.get("targets"):
                raise ValueError("Only triangle meshes without morph targets are supported")
            material = primitive.get("material")
            if material is not None and (not _integer(material) or material >= len(materials)):
                raise ValueError("Invalid mesh material")
            attributes = primitive.get("attributes")
            if not isinstance(attributes, dict) or not _integer(attributes.get("POSITION")):
                raise ValueError("Missing position accessor")
            if any(not _integer(index) or index >= len(accessors) for index in attributes.values()):
                raise ValueError("Invalid mesh attribute")
            position = accessors[attributes["POSITION"]]
            if position["type"] != "VEC3" or position["componentType"] != 5126:
                raise ValueError("Invalid position accessor")
            if any(accessors[index]["count"] != position["count"] for index in attributes.values()):
                raise ValueError("Mesh attribute counts differ")
            vertices += position["count"]
            unique_vertices += position["count"]
            if unique_vertices > MAX_VERTICES:
                raise ValueError("Model complexity exceeds limit")
            view = views[position["bufferView"]]
            start = view.get("byteOffset", 0) + position.get("byteOffset", 0)
            stride = view.get("byteStride", 12)
            for index in range(position["count"]):
                values = struct.unpack_from("<fff", binary, start + index * stride)
                if any(not math.isfinite(value) or abs(value) > 100_000 for value in values):
                    raise ValueError("Invalid vertex position")
            indices = primitive.get("indices")
            if indices is None:
                count = position["count"]
            else:
                if not _integer(indices) or indices >= len(accessors):
                    raise ValueError("Invalid indices")
                accessor = accessors[indices]
                if accessor["type"] != "SCALAR" or accessor["componentType"] not in (5121, 5123, 5125):
                    raise ValueError("Invalid index accessor")
                count = accessor["count"]
                view = views[accessor["bufferView"]]
                size = _COMPONENT_BYTES[accessor["componentType"]]
                if view.get("byteStride", size) != size:
                    raise ValueError("Invalid index stride")
                start = view.get("byteOffset", 0) + accessor.get("byteOffset", 0)
                code = {5121: "B", 5123: "H", 5125: "I"}[accessor["componentType"]]
                if any(index[0] >= position["count"]
                       for index in struct.iter_unpack("<" + code, binary[start:start + count * size])):
                    raise ValueError("Index exceeds vertex count")
            if count % 3:
                raise ValueError("Invalid triangle count")
            triangles += count // 3
            unique_triangles += count // 3
            if unique_triangles > MAX_TRIANGLES:
                raise ValueError("Model complexity exceeds limit")
        mesh_costs.append((vertices, triangles, len(primitives)))
    nodes = _array(document, "nodes", 256)
    if not nodes:
        raise ValueError("Model has no nodes")
    parents = set()
    for node in nodes:
        if "skin" in node or "camera" in node or "weights" in node:
            raise ValueError("Unsupported node")
        for field, size in (("translation", 3), ("rotation", 4), ("scale", 3), ("matrix", 16)):
            if field in node:
                value = node[field]
                if (not isinstance(value, list) or len(value) != size
                        or any(type(component) not in (int, float) or abs(component) > 100_000
                               or not math.isfinite(component) for component in value)):
                    raise ValueError("Invalid node transform")
        if "matrix" in node and any(field in node for field in ("translation", "rotation", "scale")):
            raise ValueError("Invalid node transform")
        mesh_id = node.get("mesh")
        if "mesh" in node and (not _integer(mesh_id) or mesh_id >= len(meshes)):
            raise ValueError("Invalid node mesh")
        children = node.get("children", [])
        if not isinstance(children, list):
            raise ValueError("Invalid node children")
        for child in children:
            if not _integer(child) or child >= len(nodes) or child in parents:
                raise ValueError("Invalid node hierarchy")
            parents.add(child)
    visited = set()
    active = set()

    def visit(index):
        if index in active:
            raise ValueError("Cyclic node hierarchy")
        if index in visited:
            return
        active.add(index)
        for child in nodes[index].get("children", []):
            visit(child)
        active.remove(index)
        visited.add(index)

    for index in range(len(nodes)):
        visit(index)
    scenes = _array(document, "scenes", 16)
    scene_index = document.get("scene", 0)
    if not scenes or not _integer(scene_index) or scene_index >= len(scenes):
        raise ValueError("Model has no default scene")
    roots = scenes[scene_index].get("nodes")
    if not isinstance(roots, list) or not roots:
        raise ValueError("Invalid scene roots")
    if any(not _integer(index) or index >= len(nodes) or index in parents for index in roots):
        raise ValueError("Invalid scene root")
    if len(set(roots)) != len(roots):
        raise ValueError("Duplicate scene root")
    rendered = set()

    def collect(index):
        if index in rendered:
            return
        rendered.add(index)
        for child in nodes[index].get("children", []):
            collect(child)

    for root in roots:
        collect(root)
    costs = [mesh_costs[nodes[index]["mesh"]] for index in rendered if "mesh" in nodes[index]]
    if (not costs or sum(cost[0] for cost in costs) > MAX_VERTICES
            or sum(cost[1] for cost in costs) > MAX_TRIANGLES or sum(cost[2] for cost in costs) > 64):
        raise ValueError("Model complexity exceeds limit")
    animations = _array(document, "animations", 8)
    sample_count = 0
    for animation in animations:
        samplers, channels = animation.get("samplers"), animation.get("channels")
        if (not isinstance(samplers, list) or not 1 <= len(samplers) <= 128
                or not isinstance(channels, list) or not 1 <= len(channels) <= 128):
            raise ValueError("Invalid animation")
        for channel in channels:
            if not isinstance(channel, dict) or not isinstance(channel.get("target"), dict):
                raise ValueError("Invalid animation channel")
            target, sampler_id = channel["target"], channel.get("sampler")
            node_id, path = target.get("node"), target.get("path")
            if (not _integer(sampler_id) or sampler_id >= len(samplers)
                    or not _integer(node_id) or node_id >= len(nodes)
                    or path not in ("translation", "rotation", "scale")):
                raise ValueError("Invalid animation target")
            sampler = samplers[sampler_id]
            if not isinstance(sampler, dict) or sampler.get("interpolation", "LINEAR") not in ("LINEAR", "STEP"):
                raise ValueError("Unsupported animation sampler")
            inputs, outputs = sampler.get("input"), sampler.get("output")
            if (not _integer(inputs) or inputs >= len(accessors)
                    or not _integer(outputs) or outputs >= len(accessors)):
                raise ValueError("Invalid animation accessors")
            times, values = accessors[inputs], accessors[outputs]
            expected_type = "VEC4" if path == "rotation" else "VEC3"
            if (times["type"] != "SCALAR" or times["componentType"] != 5126
                    or values["type"] != expected_type or values["componentType"] != 5126
                    or times["count"] != values["count"]):
                raise ValueError("Invalid animation data")
            sample_count += times["count"]
            if sample_count > 20_000:
                raise ValueError("Animation exceeds limit")
            last_time = -1.0
            for accessor in (times, values):
                view = views[accessor["bufferView"]]
                start = view.get("byteOffset", 0) + accessor.get("byteOffset", 0)
                elements = _ELEMENTS[accessor["type"]]
                stride = view.get("byteStride", elements * 4)
                for index in range(accessor["count"]):
                    sample = struct.unpack_from("<" + "f" * elements, binary, start + index * stride)
                    if any(not math.isfinite(value) or abs(value) > 100_000 for value in sample):
                        raise ValueError("Invalid animation value")
                    if accessor is times:
                        if sample[0] <= last_time:
                            raise ValueError("Invalid animation times")
                        last_time = sample[0]
