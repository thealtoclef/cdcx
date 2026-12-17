use pyo3::create_exception;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;

mod glue;
mod mysql;
mod postgres;
mod spanner;

create_exception!(
    cdcx,
    CdcxError,
    PyRuntimeError,
    "A cdcx read failed; the message names what and where"
);

pub(crate) fn to_py_err(err: impl std::fmt::Display) -> PyErr {
    CdcxError::new_err(err.to_string())
}

/// One worker thread per read: the status task and the connection keep running while Python holds a batch,
/// and the thread ends with the runtime.
pub(crate) fn new_runtime() -> PyResult<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("cdcx-read")
        .enable_all()
        .build()
        .map_err(|e| CdcxError::new_err(format!("Cannot start the async runtime: {e}")))
}

#[pymodule]
fn _cdcx(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    module.add("CdcxError", module.py().get_type::<CdcxError>())?;
    module.add_function(wrap_pyfunction!(postgres::postgres_prepare, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_drop_slot, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_current_position, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_read, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_plan_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(mysql::mysql_current_position, module)?)?;
    module.add_function(wrap_pyfunction!(mysql::mysql_read, module)?)?;
    module.add_function(wrap_pyfunction!(mysql::mysql_plan_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(mysql::mysql_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(spanner::spanner_current_position, module)?)?;
    module.add_function(wrap_pyfunction!(spanner::spanner_read, module)?)?;
    module.add_function(wrap_pyfunction!(spanner::spanner_plan_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(spanner::spanner_snapshot, module)?)?;
    module.add_class::<mysql::MysqlChanges>()?;
    module.add_class::<mysql::MysqlSnapshotRows>()?;
    module.add_class::<postgres::PostgresChanges>()?;
    module.add_class::<postgres::PostgresSnapshotRows>()?;
    module.add_class::<spanner::SpannerChanges>()?;
    module.add_class::<spanner::SpannerSnapshotRows>()?;
    Ok(())
}
