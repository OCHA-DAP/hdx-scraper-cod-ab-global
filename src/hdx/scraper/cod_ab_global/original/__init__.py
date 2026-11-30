"""Mirror OCHA COD-AB ArcGIS FeatureServer services into original/.

Uses portolan's native extract_arcgis_catalog(), skipping a service when its
ArcGIS lastEditDate fingerprint is unchanged. Metadata-only changes re-catalog it.
"""

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from subprocess import CalledProcessError

from hdx.scraper.cod_ab_global.catalog import (
    _portolan,
    portolan_add,
    read_json_state,
    write_json_state,
)
from hdx.scraper.cod_ab_global.config import (
    PORTOLAN_WORKERS,
    admin_level_full_overrides,
)
from hdx.scraper.cod_ab_global.utils import (
    fetch_metadata_table,
    generate_token,
    list_services,
)

from ._extract import (
    extract_service,
    remove_stale_services,
    reset_staging,
    service_to_path,
)
from ._metadata import (
    enrich_service_catalog,
    metadata_ahead_of_data,
    metadata_is_stale,
    write_service_metadata,
)

logger = logging.getLogger(__name__)


def _catalog_service(
    original_dir: Path, service_name: str, meta: dict | None, *, changed: bool
) -> bool:
    """Catalog a re-extracted service, or refresh a stale one's metadata only.

    Returns False only when a re-extracted service failed to catalog.
    """
    iso3, version = service_to_path(service_name)
    version_dir = original_dir / iso3 / version
    if not version_dir.exists():
        return True

    if meta:
        override = admin_level_full_overrides.get(service_name.lower())
        if override is not None:
            meta = {**meta, "admin_level_full": override}
    if not meta:
        logger.warning("No COD_Global_Metadata row for %s", service_name)
    if not changed:
        if not meta or not metadata_is_stale(version_dir, meta):
            return True
        if reason := metadata_ahead_of_data(version_dir, meta):
            logger.warning("Holding metadata for %s: %s", service_name, reason)
            return True
        logger.info("Updating metadata for %s", service_name)
        write_service_metadata(version_dir, service_name, meta)

    date_valid_on = (meta.get("date_valid_on") or "").strip() if meta else ""
    added = portolan_add(
        original_dir,
        f"{iso3}/{version}/",
        str(PORTOLAN_WORKERS),
        datetime_=date_valid_on or None,
        pmtiles=changed,
    )
    # Left stale on a failed metadata-only add so the next run retries it.
    if meta and (added or changed):
        enrich_service_catalog(version_dir, meta)
    return added or not changed


def run(original_dir: Path) -> None:
    """Mirror OCHA COD-AB ArcGIS services into original/.

    Requires: ARCGIS_USERNAME, ARCGIS_PASSWORD.
    Push is handled by __main__.py after all stages complete.
    """
    token = generate_token()
    services = list_services(token)
    logger.info("Found %d COD-AB services", len(services))
    metadata = fetch_metadata_table(token)
    logger.info("Fetched metadata for %d services", len(metadata))

    fingerprints_path = original_dir / ".state" / "fingerprints.json"
    stored_fingerprints = read_json_state(fingerprints_path)

    changed_services: dict[str, bool] = {}
    new_fingerprints: dict[str, dict[str, str]] = {}
    reset_staging(original_dir)

    with ThreadPoolExecutor(max_workers=16) as pool:
        futures = {
            pool.submit(
                extract_service, sn, token, original_dir, metadata, stored_fingerprints
            ): sn
            for sn in sorted(services)
        }
        for future in as_completed(futures):
            sn = futures[future]
            try:
                layer_updated, changed = future.result()
                new_fingerprints[sn.lower()] = layer_updated
                changed_services[sn] = changed
            except Exception:
                logger.exception("Extraction failed for %s, skipping", sn)
                # Its files are untouched, so they still match the stored fingerprint.
                if sn.lower() in stored_fingerprints:
                    new_fingerprints[sn.lower()] = stored_fingerprints[sn.lower()]

    remove_stale_services(services, original_dir)

    for service_name in sorted(changed_services):
        try:
            cataloged = _catalog_service(
                original_dir,
                service_name,
                metadata.get(service_name.lower()),
                changed=changed_services[service_name],
            )
        except Exception:
            logger.exception("Cataloging failed for %s", service_name)
            cataloged = not changed_services[service_name]
        if not cataloged:
            # No fingerprint means the next run re-extracts and re-catalogs it.
            new_fingerprints.pop(service_name.lower(), None)
    write_json_state(fingerprints_path, new_fingerprints)

    try:
        _portolan(["stac-geoparquet"], cwd=original_dir)
    except CalledProcessError:
        logger.warning("portolan stac-geoparquet reported no items, skipping")
