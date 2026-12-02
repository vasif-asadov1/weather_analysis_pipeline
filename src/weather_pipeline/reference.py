
from .validation import parse, coordinates
from .storage import publish, checksum


def validate_reference(content):
    obj = parse(content)
    records = obj.get("data") if isinstance(obj, dict) else obj

    if not isinstance(records, list) or len(records) != 81:
        raise ValueError("Expected 81 province records")

    result = {}
    names = set()
    regions = set()

    for item in records:
        if not isinstance(item, dict):
            raise ValueError("Invalid province record")

        pid = item.get("id")
        name = item.get("name")
        region_data = item.get("region")

        if type(pid) is not int or not 1 <= pid <= 81:
            raise ValueError(f"Invalid province identifier: {pid}")

        if pid in result:
            raise ValueError(f"Duplicate province identifier: {pid}")

        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"Invalid province name: {pid}")

        if name in names:
            raise ValueError(f"Duplicate province name: {name}")

        if isinstance(region_data, dict):
            region = region_data.get("tr")
        else:
            region = region_data

        if not isinstance(region, str) or not region.strip():
            raise ValueError(
                f"Invalid region for {name}: {region_data!r}"
            )

        coords = item.get("coordinates", item)

        if not isinstance(coords, dict):
            raise ValueError(f"Invalid coordinates for {name}")

        lat = coords.get("latitude")
        lon = coords.get("longitude")

        coordinates(lat, lon)

        result[pid] = {
            **item,
            "region": region,
            "latitude": lat,
            "longitude": lon,
        }

        names.add(name)
        regions.add(region)

    if len(regions) != 7:
        raise ValueError(
            f"Expected seven geographic regions, found {len(regions)}"
        )

    return result


def load_reference(path, source, client, manifest):
    if path.exists():
        content = path.read_bytes()

        if manifest.control("reference_checksum") != checksum(content):
            raise RuntimeError(
                "Reference checksum missing or mismatched; investigate"
            )

        return validate_reference(content)

    if not source.enabled:
        raise RuntimeError(
            "Reference retrieval disabled and no local file"
        )

    content = client.get(
        str(source.endpoint), {}, "reference", 0
    )

    records = validate_reference(content)

    manifest.set_control(
        "reference_checksum", checksum(content)
    )

    publish(path, content)

    return records
