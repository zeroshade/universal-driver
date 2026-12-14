use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use snafu::ResultExt;

use crate::arrow::converters::TimezoneProvider;
use crate::arrow::error::{
    ColumnConvertSnafu, InvalidScaleSnafu, PlanError, UnsupportedSnowflakeTypeSnafu,
};
use crate::arrow::fixed_i64::validate_day_time_decimal_scale;
use crate::arrow::plan::reject_nested_arrow_type;

use self::collection::DecimalWidth;

mod collection;
mod fixed;
mod int_values;
mod interval;
mod time;
mod timestamp;
mod utils;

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
        self.convert_batch_with_widths(batch, &[])
    }

    pub(super) fn convert_collected_batches(
        &self,
        wire_schema: &SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, PlanError> {
        let widths = DecimalWidth::resolve(wire_schema, &batches)?;
        batches
            .into_iter()
            .map(|batch| self.convert_batch_with_widths(batch, &widths))
            .collect()
    }

    fn convert_batch_with_widths(
        &self,
        batch: RecordBatch,
        widths: &[DecimalWidth],
    ) -> Result<RecordBatch, PlanError> {
        if !self.needs_conversion(batch.schema_ref(), widths)? {
            return Ok(batch);
        }

        let (schema, columns, _) = batch.into_parts();
        let mut converted_columns = Vec::with_capacity(columns.len());
        let mut converted_fields = Vec::with_capacity(columns.len());
        for (index, (field, column)) in schema.fields().iter().zip(columns).enumerate() {
            let (field, column) = self.convert_column(field, column, widths.get(index))?;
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

    fn needs_conversion(
        &self,
        schema: &Schema,
        widths: &[DecimalWidth],
    ) -> Result<bool, PlanError> {
        for (index, field) in schema.fields().iter().enumerate() {
            if field_needs_conversion(field, widths.get(index))? {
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
            Some("INTERVAL_DAY_TIME") => {
                validate_day_time_decimal_scale(field.data_type())?;
                Ok(DataType::Duration(TimeUnit::Nanosecond))
            }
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
        width: Option<&DecimalWidth>,
    ) -> Result<(FieldRef, ArrayRef), PlanError> {
        if let Some(DecimalWidth::Exact(output)) = width {
            return collection::convert_exact(field, column, output);
        }
        let column = match logical_type(field) {
            Some("FIXED") => {
                return fixed::convert(
                    field,
                    column,
                    self.number_to_decimal,
                    matches!(width, Some(DecimalWidth::Narrow(_))),
                    matches!(width, Some(DecimalWidth::Narrow(DataType::Int64))),
                );
            }
            Some("TIME") => time::convert(field, column),
            Some("INTERVAL_DAY_TIME") => interval::convert(
                field,
                column,
                matches!(width, Some(DecimalWidth::Narrow(_))),
            ),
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

fn field_needs_conversion(field: &Field, width: Option<&DecimalWidth>) -> Result<bool, PlanError> {
    if let Some(DecimalWidth::Exact(output)) = width {
        return Ok(output.as_ref() != field);
    }
    match logical_type(field) {
        Some("FIXED") => Ok(fixed::conversion_scale(field)?.is_some_and(|scale| {
            scale > 0
                || matches!(field.data_type(), DataType::Decimal128(_, _))
                || (matches!(width, Some(DecimalWidth::Narrow(DataType::Int64)))
                    && matches!(
                        field.data_type(),
                        DataType::Int8 | DataType::Int16 | DataType::Int32
                    ))
        })),
        Some("INTERVAL_DAY_TIME")
        | Some("TIME")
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
