#include "CArrowStreamTableIterator.hpp"

#include <exception>
#include <memory>
#include <string>
#include <utility>

#include "Python/Common.hpp"
#include "SnowflakeType.hpp"

namespace sf {

Logger* CArrowStreamTableIterator::logger =
    new Logger("snowflake.connector.CArrowStreamTableIterator");

namespace {
  constexpr char collectionFailed[] = "An earlier Arrow batch collection failed";

  void releaseStream(ArrowArrayStream* s) {
    if (s && s->release) s->release(s);
  }

  /**
   * Invokes @p convert, translating any C++ exception into a Python
   * exception. The Cython declarations of the methods below carry no
   * `except +`, so an escaping C++ exception reaches a caller that cannot
   * handle it and terminates the process. py::setPyError() acquires the GIL
   * on its own, so this is usable inside a Py_BEGIN_ALLOW_THREADS block.
   */
  template <typename Fn>
  void runTranslatingCxxExceptions(Fn&& convert) {
    try {
      convert();
    } catch (const std::exception& e) {
      py::setPyError(PyExc_Exception, e.what());
    } catch (...) {
      py::setPyError(PyExc_Exception,
                     "[Snowflake Exception] unknown error while converting Arrow columns");
    }
  }
}  // namespace

// ---------------------------------------------------------------------------
// Factory / constructor
// ---------------------------------------------------------------------------

std::unique_ptr<CArrowStreamTableIterator> CArrowStreamTableIterator::from_stream(int64_t stream_ptr, PyObject* context, bool number_to_decimal, bool force_microsecond_precision) {
  auto* stream = reinterpret_cast<ArrowArrayStream*>(stream_ptr);
  if (!stream || !stream->release) {
    PyErr_SetString(PyExc_Exception, "[Snowflake Exception] Invalid ArrowArrayStream pointer");
    return nullptr;
  }

  ArrowSchema schema{};
  int rc = stream->get_schema(stream, &schema);
  if (rc != 0) {
    const char* msg = stream->get_last_error(stream);
    std::string err = Logger::formatString(
        "[Snowflake Exception] error getting schema: %s, error code: %d", msg ? msg : "unknown", rc);
    logger->error(__FILE__, __func__, __LINE__, "%s", err.c_str());
    PyErr_SetString(PyExc_Exception, err.c_str());
    return nullptr;
  }

  return std::unique_ptr<CArrowStreamTableIterator>(
    new CArrowStreamTableIterator(stream, &schema, context, number_to_decimal, force_microsecond_precision));
}

CArrowStreamTableIterator::CArrowStreamTableIterator(ArrowArrayStream* stream, ArrowSchema* schema, PyObject* context, bool number_to_decimal, bool force_microsecond_precision)
    : m_stream(stream, releaseStream),
      m_columnCount(schema->n_children),
      m_context(context) {
  ArrowSchemaMove(schema, m_schema.get());

  char* timezone = nullptr;
  py::UniqueRef tz(PyObject_GetAttrString(m_context, "_timezone"));
  PyArg_Parse(tz.get(), "z", &timezone);

  m_converter = std::unique_ptr<ArrowTableConverter>(
    new ArrowTableConverter(number_to_decimal, force_microsecond_precision, timezone ? std::string(timezone) : std::string()));
}

// ---------------------------------------------------------------------------
// Export accessors
// ---------------------------------------------------------------------------

uintptr_t CArrowStreamTableIterator::getArrowArrayPtr() {
  return reinterpret_cast<uintptr_t>(m_exportArray.get());
}

uintptr_t CArrowStreamTableIterator::getArrowSchemaPtr() {
  return reinterpret_cast<uintptr_t>(m_exportSchema.get());
}

uintptr_t CArrowStreamTableIterator::getConvertedSchemaPtr() {
  m_streamSchemaExport.reset();
  int rc = ArrowSchemaDeepCopy(m_schema.get(), m_streamSchemaExport.get());
  if (rc != NANOARROW_OK) {
    std::string err = Logger::formatString(
        "[Snowflake Exception] error deep-copying stream schema, error code: %d", rc);
    logger->error(__FILE__, __func__, __LINE__, "%s", err.c_str());
    PyErr_SetString(PyExc_RuntimeError, err.c_str());
    return 0;
  }

  ArrowError error;

  nanoarrow::UniqueArray emptyArray;
  rc = ArrowArrayInitFromSchema(emptyArray.get(), m_schema.get(), &error);
  if (rc != NANOARROW_OK) {
    std::string err = Logger::formatString(
        "[Snowflake Exception] error initializing empty array for schema conversion: %s, error code: %d",
        ArrowErrorMessage(&error), rc);
    logger->error(__FILE__, __func__, __LINE__, "%s", err.c_str());
    PyErr_SetString(PyExc_RuntimeError, err.c_str());
    return 0;
  }
  rc = ArrowArrayFinishBuildingDefault(emptyArray.get(), &error);
  if (rc != NANOARROW_OK) {
    std::string err = Logger::formatString(
        "[Snowflake Exception] error finishing empty array: %s, error code: %d",
        ArrowErrorMessage(&error), rc);
    logger->error(__FILE__, __func__, __LINE__, "%s", err.c_str());
    PyErr_SetString(PyExc_RuntimeError, err.c_str());
    return 0;
  }

  nanoarrow::UniqueArrayView emptyView;
  rc = ArrowArrayViewInitFromSchema(emptyView.get(), m_schema.get(), &error);
  if (rc != NANOARROW_OK) {
    std::string err = Logger::formatString(
        "[Snowflake Exception] error initializing empty array view: %s, error code: %d",
        ArrowErrorMessage(&error), rc);
    logger->error(__FILE__, __func__, __LINE__, "%s", err.c_str());
    PyErr_SetString(PyExc_RuntimeError, err.c_str());
    return 0;
  }
  rc = ArrowArrayViewSetArray(emptyView.get(), emptyArray.get(), &error);
  if (rc != NANOARROW_OK) {
    std::string err = Logger::formatString(
        "[Snowflake Exception] error setting empty array view: %s, error code: %d",
        ArrowErrorMessage(&error), rc);
    logger->error(__FILE__, __func__, __LINE__, "%s", err.c_str());
    PyErr_SetString(PyExc_RuntimeError, err.c_str());
    return 0;
  }

  runTranslatingCxxExceptions([this, &emptyView] {
    for (int64_t col = 0; col < m_columnCount; col++) {
      m_converter->convertIfNeeded(m_streamSchemaExport->children[col], emptyView->children[col]);
      if (py::checkPyError()) return;
    }
  });
  if (py::checkPyError()) return 0;

  return reinterpret_cast<uintptr_t>(m_streamSchemaExport.get());
}

// ---------------------------------------------------------------------------
// Stream loading
// ---------------------------------------------------------------------------

bool CArrowStreamTableIterator::readNextBatch() {
  if (m_streamExhausted) return false;

  ArrowArrayStream* stream = m_stream.get();
  do {
    m_currentArray.reset();
    int returnCode;
    {
      Py_BEGIN_ALLOW_THREADS
      returnCode = stream->get_next(stream, m_currentArray.get());
      Py_END_ALLOW_THREADS
    }

    if (returnCode != NANOARROW_OK) {
      const char* msg = stream->get_last_error(stream);
      std::string err = Logger::formatString(
          "[Snowflake Exception] error getting next batch: %s, error code: %d", msg ? msg : "unknown", returnCode);
      logger->error(__FILE__, __func__, __LINE__, "%s", err.c_str());
      PyErr_SetString(PyExc_Exception, err.c_str());
      return false;
    }

    if (m_currentArray->release == nullptr) {
      m_streamExhausted = true;
      return false;
    }
  } while (m_currentArray->length == 0);
  return true;
}

bool CArrowStreamTableIterator::loadNextBatch() {
  if (m_collectionState == CollectionState::Failed) {
    PyErr_SetString(PyExc_RuntimeError, collectionFailed);
    return false;
  }

  m_currentArrayView.reset();
  if (m_nextBufferedBatch < m_bufferedBatches.size()) {
    m_currentArray.reset(m_bufferedBatches[m_nextBufferedBatch++].get());
  } else if (!readNextBatch()) {
    return false;
  }

  ArrowError error;
  int returnCode = ArrowArrayViewInitFromSchema(m_currentArrayView.get(), m_schema.get(), &error);
  if (returnCode != NANOARROW_OK) {
    std::string err = Logger::formatString(
        "[Snowflake Exception] error initializing ArrowArrayView: %s, error code: %d",
        ArrowErrorMessage(&error), returnCode);
    logger->error(__FILE__, __func__, __LINE__, "%s", err.c_str());
    PyErr_SetString(PyExc_Exception, err.c_str());
    return false;
  }

  returnCode = ArrowArrayViewSetArray(m_currentArrayView.get(), m_currentArray.get(), &error);
  if (returnCode != NANOARROW_OK) {
    std::string err = Logger::formatString(
        "[Snowflake Exception] error setting ArrowArrayView: %s, error code: %d",
        ArrowErrorMessage(&error), returnCode);
    logger->error(__FILE__, __func__, __LINE__, "%s", err.c_str());
    PyErr_SetString(PyExc_Exception, err.c_str());
    return false;
  }

  return true;
}

void CArrowStreamTableIterator::prepareCollection() {
  if (m_collectionState == CollectionState::Failed) {
    PyErr_SetString(PyExc_RuntimeError, collectionFailed);
    return;
  }
  if (m_collectionState == CollectionState::Prepared) return;

  runTranslatingCxxExceptions([this] {
    for (int64_t col = 0; col < m_columnCount; ++col) {
      ArrowSchema* field = m_schema->children[col];
      if (field->format[0] != 'd') continue;

      ArrowSchemaView view;
      ArrowError error;
      int rc = ArrowSchemaViewInit(&view, field, &error);
      SF_CHECK_ARROW_RC(rc, "[Snowflake Exception] error reading decimal field: %s",
                       ArrowErrorMessage(&error));
      if (view.type != NANOARROW_TYPE_DECIMAL128) continue;

      ArrowStringView logical{};
      ArrowMetadataGetValue(field->metadata, ArrowCharView("logicalType"), &logical);
      const auto type = SnowflakeType::snowflakeTypeFromString(
          std::string(logical.data, logical.size_bytes));
      ArrowStringView parameter{};
      if (type == SnowflakeType::Type::FIXED) {
        ArrowMetadataGetValue(field->metadata, ArrowCharView("scale"), &parameter);
        if (!decimal128ScaleMatches(parameter, view.decimal_scale)) continue;
      } else if (type == SnowflakeType::Type::INTERVAL_DAY_TIME) {
        ArrowMetadataGetValue(field->metadata, ArrowCharView("precision"), &parameter);
        if (view.decimal_scale != 0 || !isSimpleDayTimePrecision(parameter)) continue;
      } else {
        continue;
      }

      if (m_decimalNarrowing.empty()) m_decimalNarrowing.resize(m_columnCount);
      auto& decision = m_decimalNarrowing[col];
      decision.width = DecimalWidth::FitsInt64;
      decision.checkPandasPrecision = type == SnowflakeType::Type::FIXED && view.decimal_scale == 0;
    }

    if (m_decimalNarrowing.empty()) return;

    // Float64 and duration conversions cannot be undone without losing decimal values.
    while (readNextBatch()) {
      if (m_currentArray->n_children != m_columnCount) {
        PyErr_SetString(PyExc_Exception, "[Snowflake Exception] batch column count does not match stream schema");
        return;
      }
      ArrowError error;
      int rc = NANOARROW_OK;
      {
        Py_BEGIN_ALLOW_THREADS
        for (int64_t col = 0; col < m_columnCount; ++col) {
          auto& decision = m_decimalNarrowing[col];
          if (decision.width != DecimalWidth::FitsInt64) continue;
          ArrowArrayView column;
          ArrowArrayViewInitFromType(&column, NANOARROW_TYPE_DECIMAL128);
          rc = ArrowArrayViewSetArray(&column, m_currentArray->children[col], &error);
          if (rc != NANOARROW_OK) break;
          if (!decimal128CanNarrowToInt64(
                  &column, decision.checkPandasPrecision ? &decision.pandasPrecision : nullptr)) {
            decision.width = DecimalWidth::Preserve;
          }
        }
        Py_END_ALLOW_THREADS
      }
      SF_CHECK_ARROW_RC(rc, "[Snowflake Exception] error reading decimal column: %s",
                       ArrowErrorMessage(&error));
      m_bufferedBatches.emplace_back(std::move(m_currentArray));
    }
  });
  if (py::checkPyError()) {
    failCollection();
  } else {
    m_collectionState = CollectionState::Prepared;
  }
}

void CArrowStreamTableIterator::failCollection() {
  // A consumed prefix cannot be recovered into a complete result.
  m_collectionState = CollectionState::Failed;
  m_currentArrayView.reset();
  m_currentArray.reset();
  m_bufferedBatches.clear();
  m_exportArray.reset();
  m_exportSchema.reset();
}

// ---------------------------------------------------------------------------
// convertBatch()
// ---------------------------------------------------------------------------

void CArrowStreamTableIterator::convertBatch() {
  m_exportArray.reset();
  m_exportSchema.reset();

  int rc = ArrowSchemaDeepCopy(m_schema.get(), m_exportSchema.get());
  SF_CHECK_ARROW_RC(rc, "[Snowflake Exception] error deep-copying schema, error code: %d", rc);

  {
    Py_BEGIN_ALLOW_THREADS
    runTranslatingCxxExceptions([this] {
      for (int64_t col = 0; col < m_columnCount; col++) {
        const auto width =
            m_decimalNarrowing.empty() ? DecimalWidth::CheckBatch : m_decimalNarrowing[col].width;
        if (width != DecimalWidth::Preserve) {
          m_converter->convertIfNeeded(m_exportSchema->children[col],
                                       m_currentArrayView->children[col], width);
        }
      }
    });
    Py_END_ALLOW_THREADS
  }
  // GIL is held again - surface any error set via py::setPyError
  if (py::checkPyError()) return;

  ArrowArrayMove(m_currentArray.get(), m_exportArray.get());
}

// ---------------------------------------------------------------------------
// next()
// ---------------------------------------------------------------------------

ReturnVal CArrowStreamTableIterator::next() {
  if (!loadNextBatch()) {
    if (py::checkPyError()) {
      PyObject *type, *val, *traceback;
      PyErr_Fetch(&type, &val, &traceback);
      PyErr_Clear();
      m_currentPyException.reset(val);
      Py_XDECREF(type);
      Py_XDECREF(traceback);
      return ReturnVal(nullptr, m_currentPyException.get());
    }
    return ReturnVal(Py_None, nullptr);
  }

  convertBatch();

  if (py::checkPyError()) {
    PyObject *type, *val, *traceback;
    PyErr_Fetch(&type, &val, &traceback);
    PyErr_Clear();
    m_currentPyException.reset(val);
    Py_XDECREF(type);
    Py_XDECREF(traceback);
    return ReturnVal(nullptr, m_currentPyException.get());
  }

  return ReturnVal(Py_True, nullptr);
}

}  // namespace sf
