"""Versioned, declarative pipeline definitions; no executable expressions."""
from typing import Annotated, Literal
from decimal import Decimal
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

Column = Annotated[str,StringConstraints(strip_whitespace=True,min_length=1,max_length=128)]
Key = Annotated[str,StringConstraints(strip_whitespace=True,min_length=1,max_length=64,pattern=r"^[A-Za-z0-9_.-]+$")]
Columns = Annotated[list[Column],Field(min_length=1,max_length=100)]
Cell = Annotated[str,StringConstraints(max_length=16384)]

class StrictModel(BaseModel):
    model_config=ConfigDict(extra="forbid")

class Source(StrictModel):
    kind: Literal["csv","xlsx","sqlite"]
    sheet: Column | None = None
    table: Column | None = None
    columns: Columns | None = Field(default=None, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def options(self):
        if (self.kind=="sqlite") != (self.table is not None):
            raise ValueError("A table is required only for a SQLite source.")
        if self.sheet is not None and self.kind!="xlsx":
            raise ValueError("Sheet selection is only valid for XLSX.")
        if self.columns is not None and len(set(self.columns))!=len(self.columns):
            raise ValueError("Expected source columns must be distinct.")
        return self

class Trim(StrictModel):
    op: Literal["trim"]
    columns: Columns

class Case(StrictModel):
    op: Literal["case"]
    columns: Columns
    style: Literal["lower","upper"]

class Rename(StrictModel):
    op: Literal["rename"]
    mapping: Annotated[dict[Column,Column],Field(min_length=1,max_length=100)]

class Fill(StrictModel):
    op: Literal["fill"]
    column: Column
    value: Cell

class Deduplicate(StrictModel):
    op: Literal["deduplicate"]
    columns: Columns

Transform=Annotated[Trim|Case|Rename|Fill|Deduplicate,Field(discriminator="op")]

class RuleBase(StrictModel):
    id: Key
    severity: Literal["error","warning"]="error"

class Required(RuleBase):
    kind: Literal["required"]
    columns: Columns

class DataType(RuleBase):
    kind: Literal["type"]
    column: Column
    data_type: Literal["integer","decimal","date_iso","datetime_iso"]

class Range(RuleBase):
    kind: Literal["range"]
    column: Column
    minimum: Decimal | None = None
    maximum: Decimal | None = None

    @model_validator(mode="after")
    def bounds(self):
        if self.minimum is None and self.maximum is None:
            raise ValueError("Specify at least one bound.")
        for bound in (self.minimum,self.maximum):
            if bound is not None and not bound.is_finite():
                raise ValueError("Range bounds must be finite.")
        if self.minimum is not None and self.maximum is not None and self.minimum>self.maximum:
            raise ValueError("Minimum exceeds maximum.")
        return self

class Allowed(RuleBase):
    kind: Literal["allowed"]
    column: Column
    values: Annotated[list[Cell],Field(min_length=1,max_length=500)]

class Unique(RuleBase):
    kind: Literal["unique"]
    columns: Columns

Rule=Annotated[Required|DataType|Range|Allowed|Unique,Field(discriminator="kind")]

class Gate(StrictModel):
    max_rejected_fraction: Annotated[Decimal,Field(ge=0,le=1)]=Decimal("0")
    min_clean_rows: Annotated[int,Field(strict=True,ge=0,le=50000)]=1

class Pipeline(StrictModel):
    version: Literal[1]=1
    name: Key
    source: Source
    transforms: Annotated[list[Transform],Field(max_length=50)]=Field(default_factory=list)
    rules: Annotated[list[Rule],Field(min_length=1,max_length=100)]
    gate: Gate=Field(default_factory=Gate)

    @model_validator(mode="after")
    def unique_rule_ids(self):
        if len({rule.id for rule in self.rules})!=len(self.rules):
            raise ValueError("Rule IDs must be unique.")
        return self
