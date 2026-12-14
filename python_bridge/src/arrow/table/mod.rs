use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use snafu::ResultExt;

use crate::arrow::converters::TimezoneProvider;
use crate::arrow::error::{
    ColumnConvertSnafu, InvalidScaleSnafu, PlanError, UnsupportedSnowflakeTypeSnafu,
};
use crate::arrow::fixed_i64::{decimal128_fits_i64, is_simple_day_time_precision};
use crate::arrow::plan::reject_nested_arrow_type;

mod fixed;
mod int_values;
mod interval;
mod time;
mod timestamp;
mod utils;

#[derive(Default)]
pub(super) struct CollectionDecimalWidths {
    columns: Vec<(usize, bool)>,
}

impl CollectionDecimalWidths {
    pub(super) fn from_schema(schema: &Schema) -> Self {
        let columns = schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(index, field)| {
                let DataType::Decimal128(_, scale) = *field.data_type() else {
                    return None;
                };
                let narrowable = match logical_type(field) {
                    Some("FIXED") => fixed::decimal_scale(field, scale).is_some(),
                    Some("INTERVAL_DAY_TIME") => is_simple_day_time_precision(
                        field
                            .metadata()
                            .get("precision")
                            .and_then(|p| p.parse().ok()),
                    ),
                    _ => false,
                };
                narrowable.then_some((index, false))
            })
            .collect();
        Self { columns }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    pub(super) fn observe_batch(&mut self, batch: &RecordBatch) {
        for (index, keep_decimal) in &mut self.columns {
            // A batch that lacks the column or holds another width says
            // nothing about the Decimal128 batches, and converts on its own.
            let decimals = batch
                .columns()
                .get(*index)
                .and_then(|column| column.as_primitive_opt::<Decimal128Type>());
            if let (false, Some(decimals)) = (*keep_decimal, decimals) {
                *keep_decimal = !decimal128_fits_i64(decimals);
            }
        }
    }
}

pub(crate) struct TableConverter {
    number_to_decimal: bool,
    force_microsecond_precision: bool,
    timezone: TimezoneProvider,
}

impl TableConverter {
    pub(crate) fn new(
        number_to_decimal: bool,
        force_microsecond_precision: bool,
        timezone: Option<String>,
    ) -> Self {
        Self {
            number_to_decimal,
            force_microsecond_precision,
            timezone: TimezoneProvider::new(timezone),
        }
    }

    pub(crate) fn convert_batch(&self, batch: RecordBatch) -> Result<RecordBatch, PlanError> {
        self.convert_collected_batch(batch, &CollectionDecimalWidths::default())
    }

    pub(super) fn convert_collected_batch(
        &self,
        batch: RecordBatch,
        widths: &CollectionDecimalWidths,
    ) -> Result<RecordBatch, PlanError> {
        if !self.needs_conversion(batch.schema_ref())? {
            return Ok(batch);
        }

        let (schema, columns, _) = batch.into_parts();
        let mut converted_columns = Vec::with_capacity(columns.len());
        let mut converted_fields = Vec::with_capacity(columns.len());
        let mut decimal_columns = widths.columns.iter().copied().peekable();
        for (index, (field, column)) in schema.fields().iter().zip(columns).enumerate() {
            let width = decimal_columns.next_if(|&(col, _)| col == index);
            // Only a Decimal128 column stays as it is; an integer batch of the
            // same column still needs its scale applied.
            let keep_wide = matches!(width, Some((_, true)))
                && matches!(column.data_type(), DataType::Decimal128(..));
            let (field, column) = if keep_wide {
                (Arc::clone(field), column)
            } else {
                self.convert_column(field, column, width.is_some())?
            };
            converted_fields.push(field);
            converted_columns.push(column);
        }
        let schema =
            Schema::new_with_metadata(converted_fields, Arc::unwrap_or_clone(schema).metadata);
        RecordBatch::try_new(Arc::new(schema), converted_columns).context(ColumnConvertSnafu)
    }

    pub(crate) fn convert_schema(&self, schema: Schema) -> Result<Schema, PlanError> {
        let mut fields = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let converted = if logical_type(field) == Some("FIXED") {
                fixed::empty_field(field, self.number_to_decimal)?
            } else {
                converted_field(field, &self.output_type(field)?)
            };
            fields.push(converted);
        }
        Ok(Schema::new_with_metadata(fields, schema.metadata))
    }

    fn needs_conversion(&self, schema: &Schema) -> Result<bool, PlanError> {
        for field in schema.fields() {
            if field_needs_conversion(field)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn output_type(&self, field: &Field) -> Result<DataType, PlanError> {
        match logical_type(field) {
            Some("TIME") => {
                let scale = utils::scale(field)?;
                if !(0..=9).contains(&scale) {
                    return InvalidScaleSnafu {
                        scale,
                        logical_type: "TIME",
                    }
                    .fail();
                }
                Ok(time::data_type(scale))
            }
            Some("INTERVAL_DAY_TIME") => Ok(DataType::Duration(TimeUnit::Nanosecond)),
            Some("TIMESTAMP_NTZ") => timestamp::schema_type(
                field,
                "TIMESTAMP_NTZ",
                None,
                self.force_microsecond_precision,
            ),
            Some("TIMESTAMP_LTZ") => timestamp::schema_type(
                field,
                "TIMESTAMP_LTZ",
                self.timezone.name(),
                self.force_microsecond_precision,
            ),
            Some("TIMESTAMP_TZ") => timestamp::schema_type(
                field,
                "TIMESTAMP_TZ",
                self.timezone.name(),
                self.force_microsecond_precision,
            ),
            Some("DECFLOAT") => UnsupportedSnowflakeTypeSnafu {
                logical_type: "DECFLOAT",
            }
            .fail(),
            Some(logical @ ("ARRAY" | "MAP" | "OBJECT" | "VARIANT")) => {
                reject_nested_arrow_type(logical, field.data_type())?;
                Ok(field.data_type().clone())
            }
            _ => Ok(field.data_type().clone()),
        }
    }

    fn convert_column(
        &self,
        field: &FieldRef,
        column: ArrayRef,
        known_fits_i64: bool,
    ) -> Result<(FieldRef, ArrayRef), PlanError> {
        let column = match logical_type(field) {
            Some("FIXED") => {
                return fixed::convert(field, column, self.number_to_decimal, known_fits_i64);
            }
            Some("TIME") => time::convert(field, column),
            Some("INTERVAL_DAY_TIME") => interval::convert(field, column),
            Some("TIMESTAMP_NTZ") => {
                timestamp::convert_ntz(field, column, self.force_microsecond_precision)
            }
            Some("TIMESTAMP_LTZ") => timestamp::convert_ltz(
                field,
                column,
                self.force_microsecond_precision,
                self.timezone.name(),
            ),
            Some("TIMESTAMP_TZ") => timestamp::convert_tz(
                field,
                column,
                self.force_microsecond_precision,
                self.timezone.name(),
            ),
            Some("DECFLOAT") => UnsupportedSnowflakeTypeSnafu {
                logical_type: "DECFLOAT",
            }
            .fail(),
            Some(logical @ ("ARRAY" | "MAP" | "OBJECT" | "VARIANT")) => {
                reject_nested_arrow_type(logical, column.data_type())?;
                Ok(column)
            }
            _ => Ok(column),
        }?;
        Ok((converted_field(field, column.data_type()), column))
    }
}

fn logical_type(field: &Field) -> Option<&str> {
    field.metadata().get("logicalType").map(String::as_str)
}

fn field_needs_conversion(field: &Field) -> Result<bool, PlanError> {
    match logical_type(field) {
        Some("FIXED") => Ok(fixed::conversion_scale(field)?.is_some_and(|scale| {
            scale > 0 || matches!(field.data_type(), DataType::Decimal128(_, _))
        })),
        Some("TIME")
        | Some("INTERVAL_DAY_TIME")
        | Some("TIMESTAMP_NTZ")
        | Some("TIMESTAMP_LTZ")
        | Some("TIMESTAMP_TZ")
        | Some("DECFLOAT") => Ok(true),
        Some(logical @ ("ARRAY" | "MAP" | "OBJECT" | "VARIANT")) => {
            reject_nested_arrow_type(logical, field.data_type())?;
            Ok(false)
        }
        _ => Ok(false),
    }
}

// Passthrough keeps the wire Field (and its metadata). A type change builds a
// new Field with only name and nullability — Cython drops logicalType/scale
// on rewritten columns.
fn converted_field(field: &FieldRef, data_type: &DataType) -> FieldRef {
    if data_type == field.data_type() {
        Arc::clone(field)
    } else {
        Arc::new(Field::new(
            field.name(),
            data_type.clone(),
            field.is_nullable(),
        ))
    }
}

#[cfg(test)]
mod tests;
