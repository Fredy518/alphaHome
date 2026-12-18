"""Resolve provider-labelled revisions without inventing publication dates.

Tushare documents update_flag=1 as revised and 0 as initial:
https://tushare.pro/document/1?doc_id=122 (FAQ 7).
This selects a current source payload, not historical system availability.
"""
import hashlib
import json
from decimal import Decimal
from numbers import Number

import pandas as pd


def financial_payload_hash(row, timestamp_column='update_time'):
    """Fingerprint the complete received payload at database numeric precision."""
    normalized = {}
    for column, value in row.items():
        if column == timestamp_column:
            continue
        if pd.isna(value):
            normalized[column] = None
        elif column.endswith('_date'):
            normalized[column] = pd.Timestamp(value).date().isoformat()
        elif isinstance(value, (Number, Decimal)):
            normalized[column] = format(Decimal(str(value)).quantize(Decimal('.0001')), 'f')
        else:
            normalized[column] = str(value)
    return hashlib.sha256(json.dumps(normalized, sort_keys=True).encode()).hexdigest()


def _documented_selection(group, source_table, timestamp_column):
    if not source_table:
        return None, None
    from .financial_version_evidence import RESOLUTIONS
    for evidence in RESOLUTIONS:
        if evidence['source_table'] != source_table:
            continue
        key = evidence.get('business_key', {})
        if not key or not set(key).issubset(group.columns):
            continue
        first = group.iloc[0]
        if any((pd.Timestamp(first[column]).date().isoformat() if column.endswith('_date')
                else str(first[column])) != value for column, value in key.items()):
            continue
        hashes = group.apply(lambda row: financial_payload_hash(row, timestamp_column), axis=1)
        if set(hashes) == set(evidence['received_payload_hashes']):
            if evidence['selected_payload_hash'] not in set(hashes):
                raise ValueError('financial_source_resolution_evidence_invalid')
            selected = group.loc[hashes.eq(evidence['selected_payload_hash'])].iloc[[0]]
            return selected, evidence
    return None, None


def resolve_financial_source_versions(data, primary_keys, flag_column, timestamp_column,
                                      source_table=None):
    payload_columns = [c for c in data if c not in {flag_column, timestamp_column}]
    repeated = data.duplicated(primary_keys, keep=False)
    selected = [data.loc[~repeated, payload_columns]]
    observations = []
    documented = []
    for _, group in data.loc[repeated].groupby(primary_keys, dropna=False, sort=False):
        evidence = None
        payloads = group.drop_duplicates(subset=payload_columns)
        if len(payloads) == 1:
            chosen = payloads.iloc[[0]]
        else:
            chosen, evidence = _documented_selection(group, source_table, timestamp_column)
        if len(payloads) > 1 and evidence is None:
            if flag_column not in group:
                raise ValueError('financial_source_conflicting_versions_unverified')
            flags = group[flag_column].astype('string').str.strip()
            if flags.isna().any() or not flags.isin(['0', '1']).all():
                raise ValueError('financial_source_revision_flag_invalid')
            # A revision flag cannot select between different report identities.
            identity = [c for c in ['ann_date', 'report_type', 'comp_type'] if c in group]
            if any(group[c].nunique(dropna=False) > 1 for c in identity):
                raise ValueError('financial_source_revision_identity_conflict')
            revised = group.loc[flags.eq('1')].drop_duplicates(subset=payload_columns)
            if len(revised) != 1:
                raise ValueError('financial_source_conflicting_revised_versions')
            chosen = revised
        selected.append(chosen[payload_columns])
        if evidence is not None:
            documented.append(chosen[primary_keys + [flag_column]])
        if len(group) > 1 and flag_column in group:
            # Retain every distinct response version, including the rejected
            # original. The database writer archives these in its transaction.
            versions = group.drop(columns=[timestamp_column], errors='ignore').drop_duplicates()
            for payload in json.loads(versions.to_json(orient='records', date_format='iso')):
                payload['_resolution_policy'] = ('issuer_report_exact_payload_v1' if evidence
                                                 else 'tushare_update_flag_v1')
                if evidence:
                    payload['_resolution_evidence'] = evidence
                observations.append(payload)
    result = pd.concat(selected, ignore_index=True).sort_values(primary_keys, ignore_index=True)
    result.attrs.update(data.attrs)
    result.attrs['received_source_versions'] = observations
    if primary_keys == ['ts_code', 'end_date', 'f_ann_date'] and flag_column in data:
        # Carry compact evidence even for keys that appeared only once. JSON
        # text survives DataFrame copies without duplicating a large object tree.
        keys = data[primary_keys].copy()
        flags = data[flag_column].astype('string').str.strip()
        if not flags.isin(['0', '1']).all():
            raise ValueError('financial_source_revision_flag_invalid')
        keys['update_flag'] = flags
        keys = keys.sort_values('update_flag').drop_duplicates(primary_keys, keep='last')
        keys['issuer_verified'] = False
        if documented:
            overrides = pd.concat(documented).rename(columns={flag_column: 'update_flag'})
            overrides['issuer_verified'] = True
            keys = pd.concat([keys, overrides]).drop_duplicates(primary_keys, keep='last')
        for key in ('end_date', 'f_ann_date'):
            keys[key] = pd.to_datetime(keys[key].astype(str), errors='raise').dt.strftime('%Y-%m-%d')
        if keys[primary_keys].isna().any().any() or keys.duplicated(primary_keys).any():
            raise ValueError('financial_source_key_incomplete_or_ambiguous')
        result.attrs['financial_selected_flags'] = keys.to_json(orient='records')
    return result
