"""Per-service ArcGIS extraction into original/, plus service<->path mapping."""

import logging
from datetime import UTC, datetime
from pathlib import Path
from shutil import rmtree

from portolan_cli.extract.arcgis.orchestrator import (
    ExtractionOptions,
    extract_arcgis_catalog,
)

from hdx.scraper.cod_ab_global.catalog import remove_stale_versions
from hdx.scraper.cod_ab_global.config import ARCGIS_SERVICES_URL
from hdx.scraper.cod_ab_global.extended import _write_gpq2
from hdx.scraper.cod_ab_global.utils import fetch_json

from ._metadata import write_service_metadata

logger = logging.getLogger(__name__)


def service_to_path(service_name: str) -> tuple[str, str]:
    """Return (iso3, version) for a COD-AB service name.

    cod_ab_eth_v04 -> ("eth", "v04")
    cod_ab_eth     -> ("eth", "latest")
    """
    # cod_ab_<iso3>[_<version>]: 3 parts unversioned, 4 parts versioned
    parts = service_name.lower().split("_")
    iso3 = parts[2]
    version = parts[3] if len(parts) > 3 else "latest"  # noqa: PLR2004
    return iso3, version


def _last_edit_to_iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=UTC).isoformat(timespec="milliseconds")


def extract_service(
    service_name: str,
    token: str,
    original_dir: Path,
    metadata: dict[str, dict],
    stored_fingerprints: dict[str, dict[str, str]],
) -> tuple[dict[str, str], bool]:
    """Extract one service into original/ if its ArcGIS layers changed.

    Returns (layer_updated, changed); changed is False on a fingerprint-match
    skip, so downstream stages see this service's output as untouched.
    """
    service_url = f"{ARCGIS_SERVICES_URL}/{service_name}/FeatureServer"
    data = fetch_json(service_url, token)
    iso3, version = service_to_path(service_name)
    version_dir = original_dir / iso3 / version

    layer_updated: dict[str, str] = {}
    for layer in data.get("layers", []):
        layer_name = layer["name"].lower().replace(" ", "_")
        if layer_name.endswith("_em"):
            continue
        layer_meta = fetch_json(f"{service_url}/{layer['id']}", token)
        last_edit = (layer_meta.get("editingInfo") or {}).get("lastEditDate")
        if last_edit is not None:
            layer_updated[layer_name] = _last_edit_to_iso(last_edit)

    if (
        version_dir.exists()
        and stored_fingerprints.get(service_name.lower()) == layer_updated
    ):
        logger.debug("Skipping unchanged service %s", service_name)
        return layer_updated, False

    logger.info("Extracting %s (source changed)", service_name)
    # Hidden staging dir: never synced, and version_dir survives a failure.
    # Same <iso3>/<version> leaf names, since portolan derives titles from them.
    staging_dir = original_dir / ".extract" / iso3 / version
    rmtree(staging_dir, ignore_errors=True)
    try:
        _extract_to(staging_dir, service_url, service_name, token, metadata)
        _swap_in(staging_dir, version_dir)
    finally:
        rmtree(staging_dir, ignore_errors=True)
    return layer_updated, True


def _swap_in(staging_dir: Path, version_dir: Path) -> None:
    """Replace version_dir with staging_dir, restoring the old dir on failure."""
    old_dir = staging_dir.with_name(f"{staging_dir.name}.old")
    rmtree(old_dir, ignore_errors=True)
    moved = version_dir.exists()
    if moved:
        version_dir.rename(old_dir)
    try:
        version_dir.parent.mkdir(parents=True, exist_ok=True)
        staging_dir.rename(version_dir)
    except OSError:
        if moved:
            old_dir.rename(version_dir)
        raise
    rmtree(old_dir, ignore_errors=True)


def reset_staging(original_dir: Path) -> None:
    """Restore old service dirs a crash left mid-swap, then clear .extract/."""
    staging_root = original_dir / ".extract"
    for old_dir in staging_root.glob("*/*.old"):
        version_dir = original_dir / old_dir.parent.name / old_dir.name[: -len(".old")]
        if not version_dir.exists():
            version_dir.parent.mkdir(parents=True, exist_ok=True)
            old_dir.rename(version_dir)
    rmtree(staging_root, ignore_errors=True)


def _extract_to(
    output_dir: Path,
    service_url: str,
    service_name: str,
    token: str,
    metadata: dict[str, dict],
) -> None:
    options = ExtractionOptions(
        token=token,
        output_crs="EPSG:4326",
        retries=3,
        license="CC-BY-3.0-IGO",
        timeout=300,
    )
    report = extract_arcgis_catalog(
        service_url, output_dir, layer_exclude=["*_em"], options=options
    )
    if report.summary.failed:
        msg = f"{report.summary.failed} layer(s) failed to extract for {service_name}"
        raise RuntimeError(msg)

    for parquet_path in output_dir.glob("*/*.parquet"):
        tmp_path = parquet_path.with_suffix(".gpq2.tmp")
        _write_gpq2(parquet_path, tmp_path)
        tmp_path.replace(parquet_path)

    meta = metadata.get(service_name.lower())
    write_service_metadata(output_dir, service_name, meta)


def remove_stale_services(services: list[str], work_dir: Path) -> None:
    """Remove version directories no longer present in ArcGIS."""
    remove_stale_versions({service_to_path(s) for s in services}, work_dir)
