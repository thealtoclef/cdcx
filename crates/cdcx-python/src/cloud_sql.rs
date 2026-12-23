use std::sync::Arc;

use cdcx::cloud_sql::{
    CloudSqlBridge as NativeCloudSqlBridge, CloudSqlConfig, CloudSqlConnector, ConnectionName, IpType,
};
use pyo3::prelude::*;

use crate::{AsyncRuntime, CdcxError, to_py_err};

/// A native Cloud SQL connector and loopback bridge for one Python context.
#[pyclass(module = "cdcx.cloud_sql")]
pub(crate) struct CloudSqlBridge {
    // declared before the runtime so the bridge task is aborted while the runtime is still alive
    bridge: Option<NativeCloudSqlBridge>,
    runtime: AsyncRuntime,
}

#[pymethods]
impl CloudSqlBridge {
    #[new]
    #[pyo3(signature = (*, instance, ip_type, iam_database_authentication=false))]
    fn new(py: Python<'_>, instance: &str, ip_type: &str, iam_database_authentication: bool) -> PyResult<Self> {
        let instance: ConnectionName = instance.parse().map_err(to_py_err)?;
        let ip_type: IpType = ip_type.parse().map_err(to_py_err)?;
        let config = CloudSqlConfig {
            instance,
            ip_type,
            iam_database_authentication,
        };
        let runtime = AsyncRuntime::new()?;
        let bridge = runtime.run(py, async move {
            let connector = Arc::new(CloudSqlConnector::new(config).await?);
            NativeCloudSqlBridge::start(connector).await
        })?;
        Ok(Self {
            bridge: Some(bridge),
            runtime,
        })
    }

    /// The loopback port to use in the MySQL or PostgreSQL connection string.
    #[getter]
    fn port(&self) -> PyResult<u16> {
        self.bridge
            .as_ref()
            .map(NativeCloudSqlBridge::port)
            .ok_or_else(|| CdcxError::new_err("The Cloud SQL bridge is closed"))
    }

    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        let result = if let Some(bridge) = self.bridge.take() {
            self.runtime.run(py, async move {
                bridge.close().await;
                Ok::<(), &'static str>(())
            })
        } else {
            Ok(())
        };
        self.runtime.shutdown(py);
        result
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyResult<PyRef<'_, Self>> {
        if slf.bridge.is_none() {
            return Err(CdcxError::new_err("The Cloud SQL bridge is closed"));
        }
        Ok(slf)
    }

    fn __exit__(
        &mut self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_value: Option<&Bound<'_, PyAny>>,
        traceback: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let _ = (exc_type, exc_value, traceback);
        self.close(py)
    }
}
