"""Deterministic ETL transformations, data-contract checks and row quarantine."""
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

from .config import Pipeline
from .source import Dataset, DataError, validate_header, value_text, MAX_TEXT_BYTES

@dataclass
class Result:
    columns: list[str]
    clean: list[dict]
    quarantine: list[dict]
    dropped: list[dict]
    warnings: list[dict]
    report: dict

def missing(value):
    return value.strip()==""

def require_columns(columns,requested):
    absent=sorted(set(requested)-set(columns))
    if absent:
        raise DataError("Pipeline references missing columns: "+", ".join(absent))

def decimal_value(text):
    # Reject exponents that could trigger oversized numeric coercions; allow
    # normal signed decimal strings and preserve their original representation.
    if len(text)>128 or not re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)",text):
        return None
    try:
        value=Decimal(text)
        return value if value.is_finite() else None
    except InvalidOperation:
        return None

def typed(text,kind):
    if missing(text):
        return True  # Required is an independent rule.
    if kind=="integer":
        return len(text)<=128 and bool(re.fullmatch(r"[+-]?[0-9]+",text))
    if kind=="decimal":
        return decimal_value(text) is not None
    if kind=="datetime_iso":
        # Explicit timezone, full seconds and at most microsecond precision.
        if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",text):
            return False
        try:
            return datetime.fromisoformat(text).utcoffset() is not None
        except ValueError:
            return False
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}",text):
        return False
    try:
        date.fromisoformat(text)
        return True
    except ValueError:
        return False

def transform(data, pipeline):
    columns=list(data.columns)
    current=[(n,dict(row)) for n,row in data.rows]
    dropped=[]
    stats=[]
    text_bytes=sum(len(value.encode("utf-8")) for _,row in current for value in row.values())
    for index,op in enumerate(pipeline.transforms,1):
        before=len(current)
        changed=0
        if op.op=="rename":
            require_columns(columns,op.mapping)
            new_columns=validate_header([op.mapping.get(c,c) for c in columns])
            current=[(n,{op.mapping.get(k,k):v for k,v in row.items()}) for n,row in current]
            changed=sum(k!=v for k,v in op.mapping.items())
            columns=new_columns
        elif op.op=="deduplicate":
            require_columns(columns,op.columns)
            seen=set()
            kept=[]
            for n,row in current:
                key=tuple(row[c] for c in op.columns)
                if key in seen:
                    dropped.append({"__source_record":n,"__drop_step":index,"values":dict(row)})
                else:
                    seen.add(key)
                    kept.append((n,row))
            current=kept
            changed=before-len(current)
        else:
            selected=[op.column] if op.op=="fill" else op.columns
            require_columns(columns,selected)
            if len(set(selected))!=len(selected):
                raise DataError("Repeated transform columns are not allowed.")
            for _,row in current:
                for c in selected:
                    old=row[c]
                    if op.op=="fill":
                        new=op.value if missing(old) else old
                    elif op.op=="trim":
                        new=old.strip()
                    else:
                        new=old.lower() if op.style=="lower" else old.upper()
                    row[c]=value_text(new)
                    text_bytes+=len(new.encode("utf-8"))-len(old.encode("utf-8"))
                    if text_bytes>MAX_TEXT_BYTES:
                        raise DataError("Transforms exceed the decoded text budget.")
                    changed+=new!=old
        stats.append({"step":index,"operation":op.op,"input_rows":before,"output_rows":len(current),
                      "changed":changed,"changed_unit":"columns" if op.op=="rename" else "records" if op.op=="deduplicate" else "cells"})
    return columns,current,dropped,stats

def failures(columns, current, rule):
    selected=rule.columns if rule.kind in ("required","unique") else [rule.column]
    require_columns(columns,selected)
    if len(set(selected))!=len(selected):
        raise DataError("Repeated rule columns are not allowed.")
    if rule.kind=="unique":
        groups=defaultdict(list)
        for n,row in current:
            key=tuple(row[c] for c in selected)
            if not any(missing(v) for v in key):
                groups[key].append(n)
        return {n for matches in groups.values() if len(matches)>1 for n in matches}
    result=set()
    allowed=set(rule.values) if rule.kind=="allowed" else None
    for n,row in current:
        if rule.kind=="required":
            bad=any(missing(row[c]) for c in selected)
        else:
            val=row[rule.column]
            if missing(val):
                continue
            if rule.kind=="type":
                bad=not typed(val,rule.data_type)
            elif rule.kind=="allowed":
                bad=val not in allowed
            else:
                num=decimal_value(val)
                bad=(num is None or (rule.minimum is not None and num<rule.minimum)
                     or (rule.maximum is not None and num>rule.maximum))
        if bad:
            result.add(n)
    return result

def run(data:Dataset,pipeline:Pipeline):
    if pipeline.source.columns is not None and list(data.columns)!=pipeline.source.columns:
        raise DataError("Source schema mismatch: expected the exact ordered contract columns.")
    columns,current,dropped,stats=transform(data,pipeline)
    errors=  defaultdict(list)
    warnings=defaultdict(list)
    rules=[]
    matches=0
    for rule in pipeline.rules:
        failed=failures(columns,current,rule)
        matches+=len(failed)
        if matches>250_000:
            raise DataError("Validation exceeds the 250,000 rule-match budget.")
        for number in failed:
            (errors if rule.severity=="error" else warnings)[number].append(rule.id)
        rules.append({"id":rule.id,"kind":rule.kind,"severity":rule.severity,
                      "failed_rows":len(failed),"passed_rows":len(current)-len(failed)})
    clean=[]
    quarantine=[]
    warning_rows=[]
    for number,row in current:
        item={"__source_record":number,**row}
        if errors[number]:
            quarantine.append({"__source_record":number,"__rule_ids":";".join(errors[number]),
                               "__severity":"error",**row})
        else:
            clean.append(item)
        if warnings[number]:
            warning_rows.append({"source_record":number,"rule_ids":warnings[number]})
    denominator=len(current)
    fraction=Decimal(len(quarantine))/Decimal(denominator) if denominator else Decimal(0)
    gate_passed=(fraction<=pipeline.gate.max_rejected_fraction and len(clean)>=pipeline.gate.min_clean_rows)
    if len(data.rows)!=len(clean)+len(quarantine)+len(dropped):
        raise RuntimeError("Row conservation invariant failed.")
    report={"pipeline":pipeline.name,"source":data.label,"input_rows":len(data.rows),
            "evaluated_rows":denominator,"clean_rows":len(clean),"rejected_rows":len(quarantine),
            "dropped_rows":len(dropped),"warning_rows":len(warning_rows),
            "rejected_fraction":str(fraction),"gate_passed":gate_passed,
            "gate":{"max_rejected_fraction":str(pipeline.gate.max_rejected_fraction),"min_clean_rows":pipeline.gate.min_clean_rows},
            "rules":rules,"transforms":stats}
    return Result(columns,clean,quarantine,dropped,warning_rows,report)
