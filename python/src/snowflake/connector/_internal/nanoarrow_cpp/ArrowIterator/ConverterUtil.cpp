#include "ConverterUtil.hpp"

#include <cstring>
#include <memory>
#include <string>

#include "ArrayConverter.hpp"
#include "BinaryConverter.hpp"
#include "BooleanConverter.hpp"
#include "CArrowIterator.hpp"
#include "DateConverter.hpp"
#include "DecFloatConverter.hpp"
#include "DecimalConverter.hpp"
#include "FixedInt64.hpp"
#include "FixedSizeListConverter.hpp"
#include "FloatConverter.hpp"
#include "IntConverter.hpp"
#include "IntervalConverter.hpp"
#include "IpAddressConverter.hpp"
#include "MapConverter.hpp"
#include "ObjectConverter.hpp"
#include "SnowflakeType.hpp"
#include "StringConverter.hpp"
#include "TimeConverter.hpp"
#include "TimeStampConverter.hpp"
#include "Util/Metadata.hpp"
#include "nanoarrow.hpp"

namespace sf {

namespace {

using internal::readIntegerMetadata;

bool readTemporalScale(const char* metadata, const char* logicalType, int& scale) {
  if (!readIntegerMetadata(metadata, "scale", scale)) return false;
  if (scale >= 0 && scale <= 9) return true;

  PyErr_Format(PyExc_Exception,
               "[Snowflake Exception] invalid scale value %d for %s column (expected 0-9)",
               scale, logicalType);
  return false;
}

struct TimestampChildren {
  ArrowArrayView* epoch = nullptr;
  ArrowArrayView* fraction = nullptr;
  ArrowArrayView* timezone = nullptr;
};

bool getTimestampChildren(const ArrowSchemaView& schema, ArrowArrayView* array,
                          const char* logicalType, bool needsFraction, bool needsTimezone,
                          TimestampChildren& children) {
  if (schema.type != NANOARROW_TYPE_STRUCT) {
    PyErr_Format(PyExc_Exception, "[Snowflake Exception] expected a struct for %s", logicalType);
    return false;
  }

  const struct {
    const char* name;
    ArrowType type;
    ArrowArrayView** output;
  } required[] = {
      {internal::FIELD_NAME_EPOCH.c_str(), NANOARROW_TYPE_INT64, &children.epoch},
      {internal::FIELD_NAME_FRACTION.c_str(), NANOARROW_TYPE_INT32,
       needsFraction ? &children.fraction : nullptr},
      {internal::FIELD_NAME_TIME_ZONE.c_str(), NANOARROW_TYPE_INT32,
       needsTimezone ? &children.timezone : nullptr},
  };

  for (int64_t i = 0; i < schema.schema->n_children; ++i) {
    ArrowSchema* child = schema.schema->children[i];
    if (child->name == nullptr) continue;
    for (const auto& field : required) {
      if (field.output == nullptr || std::strcmp(child->name, field.name) != 0) continue;
      if (*field.output != nullptr) {
        PyErr_Format(PyExc_Exception, "[Snowflake Exception] duplicate '%s' child for %s",
                     field.name, logicalType);
        return false;
      }
      ArrowSchemaView childView;
      ArrowError error;
      if (ArrowSchemaViewInit(&childView, child, &error) != NANOARROW_OK) {
        PyErr_Format(PyExc_Exception, "[Snowflake Exception] invalid '%s' child for %s: %s",
                     field.name, logicalType, ArrowErrorMessage(&error));
        return false;
      }
      if (childView.type != field.type) {
        PyErr_Format(PyExc_Exception, "[Snowflake Exception] '%s' child for %s must be %s",
                     field.name, logicalType, ArrowTypeString(field.type));
        return false;
      }
      *field.output = array->children[i];
      break;
    }
  }

  for (const auto& field : required) {
    if (field.output != nullptr && *field.output == nullptr) {
      PyErr_Format(PyExc_Exception, "[Snowflake Exception] missing '%s' child for %s",
                   field.name, logicalType);
      return false;
    }
  }
  if (schema.schema->n_children != 1 + needsFraction + needsTimezone) {
    PyErr_Format(PyExc_Exception, "[Snowflake Exception] unexpected extra children for %s",
                 logicalType);
    return false;
  }
  return true;
}

}  // namespace

std::shared_ptr<sf::IColumnConverter> getConverterFromSchema(ArrowSchema* schema,
                                                             ArrowArrayView* array,
                                                             PyObject* context, bool useNumpy,
                                                             ColumnLevel level, Logger* logger) {
  std::shared_ptr<sf::IColumnConverter> converter = nullptr;
  ArrowSchemaView schemaView;
  ArrowError error;
  int returnCode = 0;

  returnCode = ArrowSchemaViewInit(&schemaView, schema, &error);
  SF_CHECK_ARROW_RC_AND_RETURN(returnCode, nullptr,
                               "[Snowflake Exception] error initializing "
                               "ArrowSchemaView: %s, error code: %d",
                               ArrowErrorMessage(&error), returnCode);

  ArrowStringView snowflakeLogicalType{};
  const char* metadata = schema->metadata;
  returnCode = ArrowMetadataGetValue(metadata, ArrowCharView("logicalType"), &snowflakeLogicalType);

  SF_CHECK_ARROW_RC_AND_RETURN(returnCode, nullptr,
                               "[Snowflake Exception] error getting 'logicalType' from "
                               "Arrow metadata, error code: %d",
                               returnCode);

  if (snowflakeLogicalType.data == nullptr) {
    PyErr_SetString(PyExc_Exception, "[Snowflake Exception] missing 'logicalType' in Arrow metadata");
    return nullptr;
  }

  const auto sfType = SnowflakeType::snowflakeTypeFromString(
      std::string(snowflakeLogicalType.data, snowflakeLogicalType.size_bytes));

  switch (sfType) {
    case SnowflakeType::Type::FIXED: {
      ArrowType type = schemaView.type;
      int scale = 0;
      if (type == NANOARROW_TYPE_DECIMAL128) {
        scale = schemaView.decimal_scale;
        if (level == ColumnLevel::TopLevel) {
          ArrowStringView scaleString{};
          returnCode = ArrowMetadataGetValue(metadata, ArrowCharView("scale"), &scaleString);
          SF_CHECK_ARROW_RC_AND_RETURN(returnCode, nullptr,
                                       "[Snowflake Exception] error getting 'scale' from "
                                       "Arrow metadata, error code: %d",
                                       returnCode);
          if (decimal128ScaleMatches(scaleString, scale) && decimal128CanNarrowToInt64(array)) {
            type = NANOARROW_TYPE_INT64;
          }
        }
      } else if (metadata != nullptr && !readIntegerMetadata(metadata, "scale", scale)) {
        return nullptr;
      }

      switch (type) {
        case NANOARROW_TYPE_INT8:
        case NANOARROW_TYPE_INT16:
        case NANOARROW_TYPE_INT32:
        case NANOARROW_TYPE_INT64:
          if (scale > 0) {
            if (useNumpy) {
              converter = std::make_shared<sf::NumpyDecimalConverter>(array, scale, context);
            } else {
              converter = std::make_shared<sf::DecimalFromIntConverter>(array, scale);
            }
          } else {
            if (useNumpy) {
              converter = std::make_shared<sf::NumpyIntConverter>(array, context);
            } else {
              converter = std::make_shared<sf::IntConverter>(array);
            }
          }
          break;

        case ArrowType::NANOARROW_TYPE_DECIMAL128: {
          converter = std::make_shared<sf::DecimalFromDecimalConverter>(context, array, scale);
          break;
        }

        default: {
          std::string errorInfo = Logger::formatString(
              "[Snowflake Exception] unknown arrow internal data type(%s) "
              "for FIXED data",
              NANOARROW_TYPE_ENUM_STRING[schemaView.type]);
          logger->error(__FILE__, __func__, __LINE__, "%s", errorInfo.c_str());
          PyErr_SetString(PyExc_Exception, errorInfo.c_str());
          break;
        }
      }
      break;
    }

    case SnowflakeType::Type::ANY:
    case SnowflakeType::Type::CHAR:
    case SnowflakeType::Type::TEXT:
    case SnowflakeType::Type::VARIANT: {
      converter = std::make_shared<sf::StringConverter>(array);
      break;
    }

    case SnowflakeType::Type::BOOLEAN: {
      converter = std::make_shared<sf::BooleanConverter>(array);
      break;
    }

    case SnowflakeType::Type::REAL: {
      if (useNumpy) {
        converter = std::make_shared<sf::NumpyFloat64Converter>(array, context);
      } else {
        converter = std::make_shared<sf::FloatConverter>(array);
      }
      break;
    }

    case SnowflakeType::Type::DATE: {
      if (useNumpy) {
        converter = std::make_shared<sf::NumpyDateConverter>(array, context);
      } else {
        converter = std::make_shared<sf::DateConverter>(array);
      }
      break;
    }

    case SnowflakeType::Type::BINARY: {
      converter = std::make_shared<sf::BinaryConverter>(array);
      break;
    }

    case SnowflakeType::Type::TIME: {
      int scale;
      if (!readTemporalScale(metadata, "TIME", scale)) return nullptr;
      switch (schemaView.type) {
        case NANOARROW_TYPE_INT32:
        case NANOARROW_TYPE_INT64: {
          converter = std::make_shared<sf::TimeConverter>(array, scale);
          break;
        }

        default: {
          std::string errorInfo = Logger::formatString(
              "[Snowflake Exception] unknown arrow internal data type(%s) "
              "for TIME data",
              NANOARROW_TYPE_ENUM_STRING[schemaView.type]);
          logger->error(__FILE__, __func__, __LINE__, "%s", errorInfo.c_str());
          PyErr_SetString(PyExc_Exception, errorInfo.c_str());
          return nullptr;
        }
      }
      break;
    }

    case SnowflakeType::Type::TIMESTAMP_NTZ: {
      constexpr char logicalType[] = "TIMESTAMP_NTZ";
      int scale;
      if (!readTemporalScale(metadata, logicalType, scale)) return nullptr;
      switch (schemaView.type) {
        case NANOARROW_TYPE_INT64: {
          if (useNumpy) {
            converter =
                std::make_shared<sf::NumpyOneFieldTimeStampNTZConverter>(array, scale, context);
          } else {
            converter = std::make_shared<sf::OneFieldTimeStampNTZConverter>(array, scale, context);
          }
          break;
        }

        case NANOARROW_TYPE_STRUCT: {
          TimestampChildren children;
          if (!getTimestampChildren(schemaView, array, logicalType, true, false, children)) {
            return nullptr;
          }
          if (useNumpy) {
            converter = std::make_shared<sf::NumpyTwoFieldTimeStampNTZConverter>(
                array, children.epoch, children.fraction, scale, context);
          } else {
            converter = std::make_shared<sf::TwoFieldTimeStampNTZConverter>(
                array, children.epoch, children.fraction, scale, context);
          }
          break;
        }

        default: {
          std::string errorInfo = Logger::formatString(
              "[Snowflake Exception] unknown arrow internal data type(%s) "
              "for TIMESTAMP_NTZ data",
              NANOARROW_TYPE_ENUM_STRING[schemaView.type]);
          logger->error(__FILE__, __func__, __LINE__, "%s", errorInfo.c_str());
          PyErr_SetString(PyExc_Exception, errorInfo.c_str());
          break;
        }
      }
      break;
    }

    case SnowflakeType::Type::TIMESTAMP_LTZ: {
      constexpr char logicalType[] = "TIMESTAMP_LTZ";
      int scale;
      if (!readTemporalScale(metadata, logicalType, scale)) return nullptr;
      switch (schemaView.type) {
        case NANOARROW_TYPE_INT64: {
          converter = std::make_shared<sf::OneFieldTimeStampLTZConverter>(array, scale, context);
          break;
        }

        case NANOARROW_TYPE_STRUCT: {
          TimestampChildren children;
          if (!getTimestampChildren(schemaView, array, logicalType, true, false, children)) {
            return nullptr;
          }
          converter = std::make_shared<sf::TwoFieldTimeStampLTZConverter>(
              array, children.epoch, children.fraction, scale, context);
          break;
        }

        default: {
          std::string errorInfo = Logger::formatString(
              "[Snowflake Exception] unknown arrow internal data type(%s) "
              "for TIMESTAMP_LTZ data",
              NANOARROW_TYPE_ENUM_STRING[schemaView.type]);
          logger->error(__FILE__, __func__, __LINE__, "%s", errorInfo.c_str());
          PyErr_SetString(PyExc_Exception, errorInfo.c_str());
          break;
        }
      }
      break;
    }

    case SnowflakeType::Type::TIMESTAMP_TZ: {
      constexpr char logicalType[] = "TIMESTAMP_TZ";
      int scale;
      int byteLength = 16;
      if (!readTemporalScale(metadata, logicalType, scale) ||
          // The child of a structured type may omit byteLength.
          !readIntegerMetadata(metadata, "byteLength", byteLength, true)) {
        return nullptr;
      }
      if (byteLength != 8 && byteLength != 16) {
        PyErr_Format(PyExc_Exception, "[Snowflake Exception] unknown byteLength(%d) for TIMESTAMP_TZ",
                     byteLength);
        return nullptr;
      }

      TimestampChildren children;
      if (!getTimestampChildren(schemaView, array, logicalType, byteLength == 16, true, children)) {
        return nullptr;
      }
      if (byteLength == 8) {
        converter = std::make_shared<sf::TwoFieldTimeStampTZConverter>(
            array, children.epoch, children.timezone, scale, context);
      } else {
        converter = std::make_shared<sf::ThreeFieldTimeStampTZConverter>(
            array, children.epoch, children.fraction, children.timezone, scale, context);
      }
      break;
    }

    case SnowflakeType::Type::ARRAY: {
      switch (schemaView.type) {
        case NANOARROW_TYPE_STRING:
          converter = std::make_shared<sf::StringConverter>(array);
          break;
        case NANOARROW_TYPE_LIST:
          converter = std::make_shared<sf::ArrayConverter>(&schemaView, array, context, useNumpy);
          break;
        default: {
          std::string errorInfo = Logger::formatString(
              "[Snowflake Exception] unknown arrow internal data type(%s) "
              "for ARRAY data in %s",
              NANOARROW_TYPE_ENUM_STRING[schemaView.type], schemaView.schema->name);
          logger->error(__FILE__, __func__, __LINE__, "%s", errorInfo.c_str());
          PyErr_SetString(PyExc_Exception, errorInfo.c_str());
          break;
        }
      }
      break;
    }

    case SnowflakeType::Type::MAP: {
      switch (schemaView.type) {
        case NANOARROW_TYPE_STRING:
          converter = std::make_shared<sf::StringConverter>(array);
          break;
        case NANOARROW_TYPE_MAP:
          converter = std::make_shared<sf::MapConverter>(&schemaView, array, context, useNumpy);
          break;
        default: {
          std::string errorInfo = Logger::formatString(
              "[Snowflake Exception] unknown arrow internal data type(%s) "
              "for MAP data in %s",
              NANOARROW_TYPE_ENUM_STRING[schemaView.type], schemaView.schema->name);
          logger->error(__FILE__, __func__, __LINE__, "%s", errorInfo.c_str());
          PyErr_SetString(PyExc_Exception, errorInfo.c_str());
          break;
        }
      }
      break;
    }

    case SnowflakeType::Type::OBJECT: {
      switch (schemaView.type) {
        case NANOARROW_TYPE_STRING:
          converter = std::make_shared<sf::StringConverter>(array);
          break;
        case NANOARROW_TYPE_STRUCT:
          converter = std::make_shared<sf::ObjectConverter>(&schemaView, array, context, useNumpy);
          break;
        default: {
          std::string errorInfo = Logger::formatString(
              "[Snowflake Exception] unknown arrow internal data type(%s) "
              "for OBJECT data in %s",
              NANOARROW_TYPE_ENUM_STRING[schemaView.type], schemaView.schema->name);
          logger->error(__FILE__, __func__, __LINE__, "%s", errorInfo.c_str());
          PyErr_SetString(PyExc_Exception, errorInfo.c_str());
          break;
        }
      }
      break;
    }

    case SnowflakeType::Type::VECTOR: {
      converter = std::make_shared<sf::FixedSizeListConverter>(array);
      break;
    }

    case SnowflakeType::Type::DECFLOAT: {
      converter = std::make_shared<sf::DecFloatConverter>(*array, schemaView, *context, useNumpy);
      break;
    }

    case SnowflakeType::Type::IPADDRESS: {
      converter = std::make_shared<sf::IpAddressConverter>(array);
      break;
    }

    case SnowflakeType::Type::INTERVAL_YEAR_MONTH: {
      int scale = 0;
      if (metadata != nullptr && !readIntegerMetadata(metadata, "scale", scale)) return nullptr;
      converter = std::make_shared<sf::IntervalYearMonthConverter>(array, context, useNumpy, scale);
      break;
    }

    case SnowflakeType::Type::INTERVAL_DAY_TIME: {
      switch (schemaView.type) {
        case NANOARROW_TYPE_INT64:
          converter = std::make_shared<sf::IntervalDayTimeConverterInt>(array, context, useNumpy);
          break;
        case NANOARROW_TYPE_DECIMAL128: {
          if (schemaView.decimal_scale != 0) {
            PyErr_Format(PyExc_Exception,
                         "INTERVAL_DAY_TIME Decimal128 requires a physical scale of 0, got %d",
                         schemaView.decimal_scale);
            return nullptr;
          }
          if (level == ColumnLevel::TopLevel) {
            ArrowStringView precision = ArrowCharView(nullptr);
            returnCode = ArrowMetadataGetValue(metadata, ArrowCharView("precision"), &precision);
            SF_CHECK_ARROW_RC_AND_RETURN(
                returnCode, nullptr,
                "[Snowflake Exception] error getting 'precision' from Arrow metadata, error code: %d",
                returnCode);
            // Simple intervals used the integer callbacks whenever the nanoseconds fit.
            if (isSimpleDayTimePrecision(precision) && decimal128CanNarrowToInt64(array)) {
              converter = std::make_shared<sf::IntervalDayTimeConverterInt>(array, context, useNumpy);
              break;
            }
          }
          converter = std::make_shared<sf::IntervalDayTimeConverterDecimal>(array, context, useNumpy);
          break;
        }
        default: {
          std::string errorInfo = Logger::formatString(
              "[Snowflake Exception] unknown arrow internal data type(%s) "
              "for INTERVAL_DAY_TIME data in %s",
              NANOARROW_TYPE_ENUM_STRING[schemaView.type], schemaView.schema->name);
          logger->error(__FILE__, __func__, __LINE__, "%s", errorInfo.c_str());
          PyErr_SetString(PyExc_Exception, errorInfo.c_str());
          break;
        }
      }
      break;
    }

    default: {
      std::string errorInfo =
          Logger::formatString("[Snowflake Exception] unknown snowflake data type : %d",
                               static_cast<int>(sfType));
      logger->error(__FILE__, __func__, __LINE__, "%s", errorInfo.c_str());
      PyErr_SetString(PyExc_Exception, errorInfo.c_str());
      break;
    }
  }
  return converter;
}

}  // namespace sf

