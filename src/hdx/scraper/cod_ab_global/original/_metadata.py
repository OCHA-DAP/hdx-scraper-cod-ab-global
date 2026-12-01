"""Write COD_Global_Metadata fields into a service's catalog.json/metadata.yaml."""

import json
from pathlib import Path

import yaml
from hdx.location.country import Country

from hdx.scraper.cod_ab_global.catalog import admin_layers, read_catalog
from hdx.scraper.cod_ab_global.config import ARCGIS_SERVICES_URL

# Mirrors refactor.py's column list; written as cod_ab:* STAC properties so
# the table is reconstructable from the catalog.
_COD_AB_METADATA_FIELDS = [
    "country_name",
    "country_iso2",
    "country_iso3",
    "version",
    "admin_level_full",
    "admin_level_max",
    "admin_1_name",
    "admin_2_name",
    "admin_3_name",
    "admin_4_name",
    "admin_5_name",
    "admin_1_count",
    "admin_2_count",
    "admin_3_count",
    "admin_4_count",
    "admin_5_count",
    "admin_notes",
    "date_source",
    "date_updated",
    "date_reviewed",
    "date_metadata",
    "date_valid_on",
    "date_valid_to",
    "update_frequency",
    "update_type",
    "source",
    "contributor",
    "methodology_dataset",
    "methodology_pcodes",
    "caveats",
]


def expected_cod_ab_fields(meta: dict) -> dict:
    """Return the cod_ab:* properties a service's catalog.json should hold."""
    fields = {}
    for field in _COD_AB_METADATA_FIELDS:
        value = meta.get(field)
        if value is not None and str(value).strip():
            fields[f"cod_ab:{field}"] = value
    iso3 = (meta.get("country_iso3") or "").upper()
    if "cod_ab:country_iso2" not in fields:
        iso2 = Country.get_iso2_from_iso3(iso3) if iso3 else None
        if iso2:
            fields["cod_ab:country_iso2"] = iso2
    return fields


def _current_cod_ab_fields(data: dict) -> dict:
    return {k: v for k, v in data.items() if k.startswith("cod_ab:")}


def metadata_is_stale(service_dir: Path, meta: dict) -> bool:
    """Return True if catalog.json's cod_ab:* properties differ from `meta`."""
    if not (service_dir / "catalog.json").exists():
        return False
    data = read_catalog(service_dir)
    return _current_cod_ab_fields(data) != expected_cod_ab_fields(meta)


def metadata_ahead_of_data(service_dir: Path, meta: dict) -> str | None:
    """Return why `meta` describes data not yet served, or None if it matches."""
    current = read_catalog(service_dir)
    iso3, dir_version = service_dir.parent.name, service_dir.name

    # Only a value the catalog already publishes can be held back.
    new_version = str(meta.get("version") or "").strip().lower()
    if (
        "cod_ab:version" in current
        and new_version
        and new_version != str(current["cod_ab:version"]).lower()
    ):
        published = dir_version if dir_version != "latest" else None
        if published is None and not (service_dir.parent / new_version).exists():
            return f"version {new_version} has no published service"
        if published is not None and new_version != published:
            return f"version {new_version} does not match service {published}"

    try:
        new_level = int(meta.get("admin_level_full"))
    except (TypeError, ValueError):
        return None
    if (
        "cod_ab:admin_level_full" in current
        and new_level != current["cod_ab:admin_level_full"]
    ):
        layers = admin_layers(service_dir, iso3)
        deepest = layers[-1][0] if layers else None
        if deepest is not None and new_level > deepest:
            return f"admin_level_full {new_level} exceeds served admin{deepest}"
    return None


def enrich_service_catalog(service_dir: Path, meta: dict) -> None:
    """Write COD_Global_Metadata fields as cod_ab:* properties in catalog.json."""
    catalog_path = service_dir / "catalog.json"
    data = read_catalog(service_dir)
    if not data:
        return
    for key in _current_cod_ab_fields(data):
        del data[key]
    data.update(expected_cod_ab_fields(meta))
    catalog_path.write_text(json.dumps(data, indent=2))


def write_service_metadata(
    service_dir: Path, service_name: str, meta: dict | None
) -> None:
    """Write .portolan/metadata.yaml for a service (subcatalog)."""
    if not meta:
        return

    content: dict = {}

    contributor = (meta.get("contributor") or "").strip()
    source = (meta.get("source") or "").strip()
    if contributor and source:
        content["attribution"] = f"{contributor} / {source}"
    elif contributor or source:
        content["attribution"] = contributor or source

    content["source_url"] = f"{ARCGIS_SERVICES_URL}/{service_name}/FeatureServer"

    version = (meta.get("version") or "").strip()
    if version:
        content["upstream_version"] = version

    caveats = (meta.get("caveats") or "").strip()
    if caveats:
        content["known_issues"] = caveats

    notes = (meta.get("admin_notes") or "").strip()
    if notes:
        content["processing_notes"] = notes

    date_valid_on = (meta.get("date_valid_on") or "").strip()
    date_valid_to = (meta.get("date_valid_to") or "").strip() or None
    if date_valid_on:
        temporal: dict = {"start": date_valid_on}
        if date_valid_to:
            temporal["end"] = date_valid_to
        content["defaults"] = {"temporal": temporal}

    portolan_dir = service_dir / ".portolan"
    portolan_dir.mkdir(exist_ok=True)
    (portolan_dir / "metadata.yaml").write_text(
        yaml.dump(
            content, default_flow_style=False, allow_unicode=True, sort_keys=False
        )
    )
