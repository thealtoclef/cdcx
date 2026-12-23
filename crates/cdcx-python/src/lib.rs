use pyo3::create_exception;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;

mod cloud_sql;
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

/// A runtime for one call or one read, with one worker thread: the read's background work (a Postgres status task,
/// the connection) keeps running while Python holds a batch, and the thread ends with the runtime.
pub(crate) struct AsyncRuntime(Option<tokio::runtime::Runtime>);

impl AsyncRuntime {
    pub(crate) fn new() -> PyResult<Self> {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("cdcx-read")
            .enable_all()
            .build()
            .map(|runtime| Self(Some(runtime)))
            .map_err(|e| CdcxError::new_err(format!("Cannot start the async runtime: {e}")))
    }

    /// Runs a future to its end with the GIL released, its error raised as `CdcxError`.
    pub(crate) fn run<T, E>(&self, py: Python<'_>, future: impl Future<Output = Result<T, E>> + Send) -> PyResult<T>
    where
        T: Send,
        E: std::fmt::Display + Send,
    {
        let runtime = self
            .0
            .as_ref()
            .ok_or_else(|| CdcxError::new_err("The async runtime has shut down"))?;
        py.detach(|| runtime.block_on(future)).map_err(to_py_err)
    }

    /// Stops the runtime and its worker thread.
    pub(crate) fn shutdown(&mut self, py: Python<'_>) {
        if let Some(runtime) = self.0.take() {
            py.detach(|| drop(runtime));
        }
    }
}

impl Drop for AsyncRuntime {
    fn drop(&mut self) {
        // shutting down waits for the worker thread, and a worker logging an event takes the GIL to hand it to
        // Python, so the GIL is released while it waits
        if let Some(runtime) = self.0.take() {
            Python::attach(|py| py.detach(|| drop(runtime)));
        }
    }
}

/// Sends the events cdcx logs to Python's `logging`, on the logger named by each event's target, `cdcx.<engine>`. No tracing subscriber is installed in Python, so tracing emits each event as a `log` record,
/// which this logger hands to Python. Levels are looked up on every record rather than cached, so logging
/// configured after the import applies too; cdcx logs a few records per batch, never per row.
fn install_logging(py: Python<'_>) -> PyResult<()> {
    pyo3_log::Logger::new(py, pyo3_log::Caching::Nothing)?
        .install()
        .map(|_| ())
        .map_err(|e| CdcxError::new_err(format!("Cannot forward cdcx's logs to Python logging: {e}")))
}

#[pymodule]
fn _cdcx(module: &Bound<'_, PyModule>) -> PyResult<()> {
    install_logging(module.py())?;
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    module.add("CdcxError", module.py().get_type::<CdcxError>())?;
    module.add_function(wrap_pyfunction!(postgres::postgres_discover_tables, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_prepare, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_drop_slot, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_slot_health, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_current_position, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_read, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_plan_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(postgres::postgres_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(mysql::mysql_discover_tables, module)?)?;
    module.add_function(wrap_pyfunction!(mysql::mysql_current_position, module)?)?;
    module.add_function(wrap_pyfunction!(mysql::mysql_binlog_health, module)?)?;
    module.add_function(wrap_pyfunction!(mysql::mysql_read, module)?)?;
    module.add_function(wrap_pyfunction!(mysql::mysql_plan_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(mysql::mysql_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(spanner::spanner_discover_tables, module)?)?;
    module.add_function(wrap_pyfunction!(spanner::spanner_current_position, module)?)?;
    module.add_function(wrap_pyfunction!(spanner::spanner_read, module)?)?;
    module.add_function(wrap_pyfunction!(spanner::spanner_plan_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(spanner::spanner_snapshot, module)?)?;
    module.add_class::<cloud_sql::CloudSqlBridge>()?;
    module.add_class::<mysql::MysqlChanges>()?;
    module.add_class::<mysql::MysqlSnapshotRows>()?;
    module.add_class::<postgres::PostgresChanges>()?;
    module.add_class::<postgres::PostgresSnapshotRows>()?;
    module.add_class::<spanner::SpannerChanges>()?;
    module.add_class::<spanner::SpannerSnapshotRows>()?;
    Ok(())
}
