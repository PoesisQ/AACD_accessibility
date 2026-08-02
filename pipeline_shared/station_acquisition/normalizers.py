from __future__ import annotations

import json
import re
import unicodedata
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from .adapters import ANPAdapter, make_station_record
from .io_utils import normalize_text


def canonical_key(value: Any) -> str:
    text = unicodedata.normalize("NFKD", normalize_text(value))
    text = "".join(character for character in text if not unicodedata.combining(character))
    return re.sub(r"[^a-z0-9]+", "", text.lower())


def _lookup(row: Mapping[str, Any], candidates: Sequence[str]) -> Any:
    normalized = {canonical_key(key): value for key, value in row.items()}
    for candidate in candidates:
        key = canonical_key(candidate)
        if key in normalized and normalized[key] not in ("", None):
            return normalized[key]
    return ""


def _join_nonempty(values: Iterable[Any], separator: str = ", ") -> str:
    normalized = [normalize_text(value) for value in values if normalize_text(value)]
    return separator.join(normalized)


def normalize_generic_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    run_id: str,
    country_name: str,
    iso3: str,
    facility_type: str,
    source_id: str,
    source_table: str,
    source_url: str,
    source_updated_at: str = "",
) -> List[Dict[str, Any]]:
    output = []
    for row in rows:
        name = _lookup(
            row,
            (
                "station_name",
                "name",
                "store",
                "location name",
                "location",
                "nama_lokasi",
                "nombre",
                "nombre_comercial",
                "nombre_comercial_eds",
                "estacion",
                "razon_social",
                "razão social",
                "empresa",
                "denominacion",
                "naziv",
                "nume",
                "brand",
            ),
        )
        address = _lookup(
            row,
            (
                "station_address",
                "address",
                "direccion",
                "dirección",
                "endereco",
                "domicilio",
                "ubicacion",
                "localizacion",
                "location",
                "alamat",
                "street",
                "adresa",
            ),
        )
        municipality = _lookup(
            row,
            (
                "municipio",
                "municipality",
                "locality",
                "ciudad",
                "city",
                "kabupaten_kota",
                "grad",
                "opstina",
                "localitate",
            ),
        )
        region = _lookup(
            row,
            (
                "provincia",
                "province",
                "region",
                "departamento",
                "estado",
                "state",
                "uf",
                "provinsi",
                "judet",
            ),
        )
        if municipality and normalize_text(municipality).lower() not in normalize_text(address).lower():
            address = _join_nonempty((address, municipality, region))
        output.append(
            make_station_record(
                run_id=run_id,
                country_name=country_name,
                iso3=iso3,
                facility_type=facility_type,
                source_id=source_id,
                source_table=source_table,
                source_url=source_url,
                source_record_id=_lookup(
                    row,
                    ("station_id", "id", "codigo_simp", "codigosimp", "cnpj", "codigo", "code", "objectid"),
                ),
                name=name,
                lon=_lookup(
                    row,
                    (
                        "station_lon",
                        "longitude",
                        "longtitude",
                        "longitud",
                        "longitude_wgs84",
                        "lon",
                        "lng",
                        "x",
                        "_longitude",
                    ),
                ),
                lat=_lookup(
                    row,
                    (
                        "station_lat",
                        "latitude",
                        "lat",
                        "latitud",
                        "latitude_wgs84",
                        "y",
                        "_latitude",
                    ),
                ),
                address=address,
                region1=region,
                region2=municipality,
                category=_lookup(row, ("category", "categoria", "tipo", "producto", "combustible")),
                source_updated_at=source_updated_at,
                attributes=row,
            )
        )
    return output


def normalize_ocm_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    run_id: str,
    country_name: str,
    iso3: str,
    source_table: str,
    source_url: str,
) -> List[Dict[str, Any]]:
    output: List[Dict[str, Any]] = []
    for row in rows:
        address_info = dict(row.get("AddressInfo") or {})
        operator = dict(row.get("OperatorInfo") or {})
        data_provider = dict(row.get("DataProvider") or {})
        connections = list(row.get("Connections") or [])
        address = _join_nonempty(
            (
                address_info.get("AddressLine1"),
                address_info.get("AddressLine2"),
                address_info.get("Town"),
                address_info.get("StateOrProvince"),
                address_info.get("Postcode"),
            )
        )
        output.append(
            make_station_record(
                run_id=run_id,
                country_name=country_name,
                iso3=iso3,
                facility_type="EV",
                source_id="openchargemap",
                source_table=source_table,
                source_url=source_url,
                source_record_id=row.get("ID", ""),
                name=address_info.get("Title") or operator.get("Title"),
                lon=address_info.get("Longitude"),
                lat=address_info.get("Latitude"),
                address=address,
                region1=address_info.get("StateOrProvince", ""),
                region2=address_info.get("Town", ""),
                category="; ".join(
                    sorted(
                        {
                            normalize_text((connection.get("ConnectionType") or {}).get("Title", ""))
                            for connection in connections
                            if normalize_text((connection.get("ConnectionType") or {}).get("Title", ""))
                        }
                    )
                ),
                source_updated_at=row.get("DateLastStatusUpdate") or row.get("DateCreated", ""),
                attributes={
                    **dict(row),
                    "_data_provider_attribution": data_provider.get("Attribution", ""),
                    "_data_provider_license": data_provider.get("License", ""),
                },
            )
        )
    return output


def normalize_chile_ecocarga_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    run_id: str,
    source_table: str,
    source_url: str,
) -> List[Dict[str, Any]]:
    grouped: Dict[str, Dict[str, Any]] = {}
    for row in rows:
        name = normalize_text(_lookup(row, ("nombre", "name")))
        address = normalize_text(_lookup(row, ("direccion", "address")))
        lon = _lookup(row, ("longitud", "longitude"))
        lat = _lookup(row, ("latitud", "latitude"))
        key = canonical_key("|".join((name, address, str(lon), str(lat))))
        if key not in grouped:
            grouped[key] = {
                "base": dict(row),
                "connections": [],
            }
        grouped[key]["connections"].append(
            {
                "type": _lookup(row, ("conectores.tipo", "tipo")),
                "charge": _lookup(row, ("conectores.carga", "carga")),
                "charger_power_kw": _lookup(row, ("potencia cargador (kW)",)),
            }
        )

    output: List[Dict[str, Any]] = []
    for group in grouped.values():
        row = group["base"]
        connections = group["connections"]
        output.append(
            make_station_record(
                run_id=run_id,
                country_name="Chile",
                iso3="CHL",
                facility_type="EV",
                source_id="cl_ecocarga_xlsx",
                source_table=source_table,
                source_url=source_url,
                name=_lookup(row, ("nombre", "name")),
                lon=_lookup(row, ("longitud", "longitude")),
                lat=_lookup(row, ("latitud", "latitude")),
                address=_join_nonempty(
                    (
                        _lookup(row, ("direccion", "address")),
                        _lookup(row, ("comuna",)),
                        _lookup(row, ("region",)),
                    )
                ),
                region1=_lookup(row, ("region",)),
                region2=_lookup(row, ("comuna",)),
                category="; ".join(
                    sorted(
                        {
                            normalize_text(connection.get("type", ""))
                            for connection in connections
                            if normalize_text(connection.get("type", ""))
                        }
                    )
                ),
                source_updated_at=_lookup(row, ("fecha revision",)),
                attributes={
                    "station": row,
                    "connections": connections,
                    "connection_row_count": len(connections),
                },
            )
        )
    return output


def normalize_nz_eeca_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    run_id: str,
    source_id: str,
    source_table: str,
    source_url: str,
    cofunded: bool = False,
) -> List[Dict[str, Any]]:
    """Collapse EECA unit/connector rows to physical charging sites."""
    grouped: Dict[str, Dict[str, Any]] = {}
    for row_number, raw in enumerate(rows, start=2):
        row = dict(raw)
        site_id = normalize_text(
            _lookup(row, ("SiteId", "ApplicationId", "Address"))
        )
        address = normalize_text(_lookup(row, ("Address",)))
        lat = _lookup(row, ("Latitude",))
        lon = _lookup(row, ("Longitude",))
        key = canonical_key("|".join((site_id, address, str(lat), str(lon))))
        if not key:
            key = "row{}".format(row_number)
        bucket = grouped.setdefault(
            key,
            {
                "site_id": site_id,
                "address": address,
                "latitude": lat,
                "longitude": lon,
                "locality": _lookup(row, ("Locality",)),
                "region": _lookup(row, ("Region",)),
                "district": _lookup(row, ("District",)),
                "owner": _lookup(row, ("Owner", "Applicant")),
                "operator": _lookup(row, ("Operator", "Applicant")),
                "status_values": set(),
                "connectors": [],
                "unit_ids": [],
                "source_rows": [],
            },
        )
        status = normalize_text(_lookup(row, ("Status",)))
        if status:
            bucket["status_values"].add(status)
        connector = {
            "unit_id": _lookup(row, ("UnitId", "ApplicationId")),
            "points": _lookup(row, ("Points",)),
            "current": _lookup(row, ("Current",)),
            "kw_rated": _lookup(row, ("KwRated",)),
            "connectors": _lookup(row, ("Connectors",)),
            "date_first_operational": _lookup(row, ("DateFirstOperational", "GoLiveDate")),
        }
        bucket["connectors"].append(connector)
        if connector["unit_id"]:
            bucket["unit_ids"].append(connector["unit_id"])
        bucket["source_rows"].append(row_number)

    output: List[Dict[str, Any]] = []
    for bucket in grouped.values():
        output.append(
            make_station_record(
                run_id=run_id,
                country_name="New Zealand",
                iso3="NZL",
                facility_type="EV",
                source_id=source_id,
                source_table=source_table,
                source_url=source_url,
                source_record_id=bucket["site_id"],
                name=bucket["site_id"] or bucket["address"],
                lon=bucket["longitude"],
                lat=bucket["latitude"],
                address=bucket["address"],
                region1=bucket["region"],
                region2=bucket["district"] or bucket["locality"],
                category="; ".join(
                    sorted(
                        {
                            normalize_text(item.get("connectors") or item.get("current"))
                            for item in bucket["connectors"]
                            if normalize_text(item.get("connectors") or item.get("current"))
                        }
                    )
                ),
                source_updated_at="",
                attributes={
                    "owner": bucket["owner"],
                    "operator": bucket["operator"],
                    "statuses": sorted(bucket["status_values"]),
                    "connectors": bucket["connectors"],
                    "unit_ids": bucket["unit_ids"],
                    "source_row_numbers": bucket["source_rows"],
                    "cofunded_dataset": cofunded,
                },
            )
        )
    return output


def normalize_anp_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    run_id: str,
    facility_type: str,
    source_table: str,
    source_url: str,
) -> List[Dict[str, Any]]:
    output = []
    for row in rows:
        if facility_type == "CNG" and not ANPAdapter.is_cng(row):
            continue
        products = [
            normalize_text(product.get("produto", ""))
            for product in row.get("produtos", []) or []
            if normalize_text(product.get("produto", ""))
        ]
        output.append(
            make_station_record(
                run_id=run_id,
                country_name="Brazil",
                iso3="BRA",
                facility_type=facility_type,
                source_id="br_anp_api",
                source_table=source_table,
                source_url=source_url,
                source_record_id=row.get("codigoSIMP") or row.get("cnpj"),
                name=row.get("razaoSocial", ""),
                # The documented decimal fields are directly usable. ANP4C fields
                # are DMS text (for example ``-40:34:43,433``) and must never be
                # passed to decimal-coordinate validation without conversion.
                lon=row.get("longitude"),
                lat=row.get("latitude"),
                address=_join_nonempty(
                    (
                        row.get("endereco"),
                        row.get("complemento"),
                        row.get("bairro"),
                        row.get("municipio"),
                        row.get("uf"),
                        row.get("cep"),
                    )
                ),
                region1=row.get("uf", ""),
                region2=row.get("municipio", ""),
                category="; ".join(products),
                source_updated_at=row.get("dataObtencao", ""),
                attributes=row,
            )
        )
    return output


def normalize_overture_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    run_id: str,
    country_name: str,
    iso3: str,
    facility_type: str,
    source_table: str,
    release_id: str,
) -> List[Dict[str, Any]]:
    allowlist = {
        "PTR": {"gas_station", "fuel_station", "petrol_station"},
        "EV": {"electric_vehicle_charging_station", "ev_charging_station", "charging_station"},
    }[facility_type]
    output = []
    for row in rows:
        categories = {
            normalize_text(row.get("category_primary", "")).lower(),
            normalize_text(row.get("taxonomy_primary", "")).lower(),
            normalize_text(row.get("basic_category", "")).lower(),
        }
        matched = sorted(category for category in categories if category in allowlist)
        if not matched:
            continue
        address = _join_nonempty(
            (row.get("address"), row.get("locality"), row.get("region"), row.get("postcode"))
        )
        output.append(
            make_station_record(
                run_id=run_id,
                country_name=country_name,
                iso3=iso3,
                facility_type=facility_type,
                source_id="overture_places",
                source_table=source_table,
                source_url="https://stac.overturemaps.org/{}/places/place/collection.json".format(release_id),
                source_record_id=row.get("id", ""),
                name=row.get("name", ""),
                lon=row.get("longitude", ""),
                lat=row.get("latitude", ""),
                address=address,
                region1=row.get("region", ""),
                region2=row.get("locality", ""),
                category="; ".join(matched),
                source_updated_at=release_id,
                attributes=row,
            )
        )
    return output


def split_epm_rows(rows: Sequence[Mapping[str, Any]], facility_type: str) -> List[Mapping[str, Any]]:
    output = []
    for row in rows:
        text = " ".join(
            normalize_text(row.get(key, ""))
            for key in ("tipo_de_estacion", "tipo", "estaci_n", "estándar_cargador", "est_ndar_cargador")
        ).lower()
        if facility_type == "CNG" and re.search(r"\b(gnv|gas natural)\b", text):
            output.append(row)
        elif facility_type == "EV" and re.search(r"\b(el[eé]ctr|carga|charger|j1772|chademo|ccs)\w*", text):
            output.append(row)
    return output
