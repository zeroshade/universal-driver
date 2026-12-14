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

    pub(super) fn convert_collected_batches<E: From<PlanError>>(
        &self,
        wire_schema: &SchemaRef,
        batches: impl IntoIterator<Item = Result<RecordBatch, E>>,
    ) -> Result<Vec<RecordBatch>, E> {
        let resolve_widths = DecimalWidth::requires_resolution(wire_schema);
        let mut collected = Vec::new();
        for batch in batches {
            let batch = batch?;
            collection::validate_fields(wire_schema, batch.schema_ref())?;
            if resolve_widths {
                if collected.last().is_none_or(|previous: &RecordBatch| {
                    !Arc::ptr_eq(previous.schema_ref(), batch.schema_ref())
                }) {
                    self.validate_collection_fields(batch.schema_ref())?;
                }
                collected.push(batch);
            } else {
                collected.push(self.convert_batch(batch)?);
            }
        }
        if !resolve_widths {
            return Ok(collected);
        }

        // Keep the coefficients until we know a single width is safe for the result.
        let widths = DecimalWidth::resolve(wire_schema, &collected)?;
        collected
            .into_iter()
            .map(|batch| {
                self.convert_batch_with_widths(batch, &widths)
                    .map_err(E::from)
            })
            .collect()
    }

    fn validate_collection_fields(&self, schema: &Schema) -> Result<(), PlanError> {
        for field in schema.fields() {
            if logical_type(field) == Some("FIXED") {
                fixed::conversion_scale(field)?;
            } else {
                self.output_type(field)?;
            }
        }
        Ok(())
    }

    fn convert_batch_with_widths(
        &self,
        batch: RecordBatch,
        widths: &[DecimalWidth],
    ) -> Result<RecordBatch, PlanError> {
        let convert = |index, field: &FieldRef, column: &ArrayRef| -> Result<_, PlanError> {
            let width = widths.get(index);
            if !field_needs_conversion(field, column, width)? {
                return Ok(None);
            }
            let (new_field, new_column) = self.convert_column(field, Arc::clone(column), width)?;
            Ok(
                (!Arc::ptr_eq(field, &new_field) || !Arc::ptr_eq(column, &new_column))
                    .then_some((new_field, new_column)),
            )
        };

        // A nullable integer may turn out to be safe after inspecting its values.
        // Only rebuild the batch once a converter changes a field or column.
        let mut first_change = None;
        for (index, (field, column)) in batch
            .schema_ref()
            .fields()
            .iter()
            .zip(batch.columns())
            .enumerate()
        {
            if let Some(converted) = convert(index, field, column)? {
                first_change = Some((index, converted));
                break;
            }
        }
        let Some((index, (field, column))) = first_change else {
            return Ok(batch);
        };

        let (schema, mut columns, _) = batch.into_parts();
        let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
        fields[index] = field;
        columns[index] = column;
        for (index, (field, column)) in schema
            .fields()
            .iter()
            .zip(&mut columns)
            .enumerate()
            .skip(index + 1)
        {
            if let Some((new_field, new_column)) = convert(index, field, column)? {
                fields[index] = new_field;
                *column = new_column;
            }
        }
        let schema = Schema::new_with_metadata(fields, Arc::unwrap_or_clone(schema).metadata);
        RecordBatch::try_new(Arc::new(schema), columns).context(ColumnConvertSnafu)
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

fn field_needs_conversion(
    field: &Field,
    column: &ArrayRef,
    width: Option<&DecimalWidth>,
) -> Result<bool, PlanError> {
    if let Some(DecimalWidth::Exact(output)) = width {
        return Ok(output.as_ref() != field);
    }
    match logical_type(field) {
        Some("FIXED") => {
            let scale = fixed::conversion_scale(field)?;
            Ok(scale.is_some_and(|scale| {
                scale > 0
                    || matches!(field.data_type(), DataType::Decimal128(_, _))
                    || (matches!(width, Some(DecimalWidth::Narrow(DataType::Int64)))
                        && matches!(
                            field.data_type(),
                            DataType::Int8 | DataType::Int16 | DataType::Int32
                        ))
            }) || (matches!(width, None | Some(DecimalWidth::PerBatch))
                && fixed::nullable_unscaled_with_nulls(field, column, scale)))
        }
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
