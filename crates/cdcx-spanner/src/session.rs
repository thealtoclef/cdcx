use google_cloud_auth::credentials::{Builder as DefaultCredentials, anonymous, service_account};
use google_cloud_spanner::client::{DatabaseClient, Spanner};
use google_cloud_spanner::result::{ResultSet, Row};
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::value::Value;

use crate::{Error, Result, SpannerPosition};

/// The database a read connects to, and how it authenticates.
#[derive(Debug, Clone)]
pub struct Connection {
    /// the database's resource name: `projects/<project>/instances/<instance>/databases/<database>`
    pub database: String,
    pub credentials: Credentials,
}

/// How a read authenticates to Spanner.
#[derive(Clone)]
pub enum Credentials {
    /// Google's Application Default Credentials: `GOOGLE_APPLICATION_CREDENTIALS`, the gcloud user, or the
    /// metadata server of the machine
    ApplicationDefault,
    /// a service account key, as the JSON Google issues it
    ServiceAccountKey(String),
    /// the Spanner emulator at `host:port`, over plain gRPC without credentials
    Emulator { host: String },
}

impl std::fmt::Debug for Credentials {
    // a service account key is a secret, so it is never printed
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ApplicationDefault => f.write_str("ApplicationDefault"),
            Self::ServiceAccountKey(_) => f.write_str("ServiceAccountKey(..)"),
            Self::Emulator { host } => f.debug_struct("Emulator").field("host", host).finish(),
        }
    }
}

/// The variable the Spanner client reads by itself, which sends every connection to the emulator it names.
const EMULATOR_HOST_VARIABLE: &str = "SPANNER_EMULATOR_HOST";

/// A client of the connection's database.
pub(crate) async fn connect(connection: &Connection) -> Result<DatabaseClient> {
    check_database_name(&connection.database)?;
    check_emulator_variable(
        &connection.credentials,
        std::env::var(EMULATOR_HOST_VARIABLE).ok().as_deref(),
    )?;
    let builder = Spanner::builder();
    let builder = match &connection.credentials {
        Credentials::ApplicationDefault => {
            builder.with_credentials(DefaultCredentials::default().build().map_err(|err| Error::Connection {
                message: format!("cannot load Application Default Credentials: {err}"),
            })?)
        }
        Credentials::ServiceAccountKey(key) => {
            let key = serde_json::from_str(key).map_err(|err| Error::Connection {
                message: format!("the service account key is not JSON: {err}"),
            })?;
            let credentials = service_account::Builder::new(key)
                .build()
                .map_err(|err| Error::Connection {
                    message: format!("the service account key is not valid: {err}"),
                })?;
            builder.with_credentials(credentials)
        }
        Credentials::Emulator { host } => builder
            .with_endpoint(format!("http://{host}"))
            .with_credentials(anonymous::Builder::new().build()),
    };
    let spanner = builder.build().await.map_err(|err| Error::Connection {
        message: format!("cannot start the Spanner client: {err}"),
    })?;
    spanner
        .database_client(&connection.database)
        .build()
        .await
        .map_err(|err| Error::Connection {
            message: format!("cannot open database {}: {err}", connection.database),
        })
}

/// Fails when the client's emulator variable would send the connection elsewhere than its credentials say.
fn check_emulator_variable(credentials: &Credentials, variable: Option<&str>) -> Result<()> {
    match (credentials, variable) {
        (_, None) => Ok(()),
        (Credentials::Emulator { host }, Some(value)) if value == host => Ok(()),
        (_, Some(value)) => Err(Error::Connection {
            message: format!(
                "{EMULATOR_HOST_VARIABLE} is set to {value:?}, which sends the Spanner client to that emulator \
                 whatever the connection says; unset it"
            ),
        }),
    }
}

fn check_database_name(database: &str) -> Result<()> {
    let parts: Vec<&str> = database.split('/').collect();
    let valid = matches!(
        parts.as_slice(),
        ["projects", project, "instances", instance, "databases", name]
            if !project.is_empty() && !instance.is_empty() && !name.is_empty()
    );
    match valid {
        true => Ok(()),
        false => Err(Error::Connection {
            message: format!(
                "database {database:?} is not a resource name of the form projects/<project>/instances/<instance>/databases/<database>"
            ),
        }),
    }
}

/// Runs a query in a single-use, strong read-only transaction: it reads at one timestamp and holds nothing after.
pub(crate) async fn query(client: &DatabaseClient, statement: Statement, context: &str) -> Result<ResultSet> {
    client
        .single_use()
        .build()
        .execute_query(statement)
        .await
        .map_err(|source| Error::Spanner {
            context: context.to_owned(),
            source,
        })
}

/// All rows of a query.
pub(crate) async fn query_rows(client: &DatabaseClient, statement: Statement, context: &str) -> Result<Vec<Row>> {
    let mut rows = query(client, statement, context).await?;
    let mut all = Vec::new();
    while let Some(row) = rows.next().await {
        all.push(row.map_err(|source| Error::Spanner {
            context: context.to_owned(),
            source,
        })?);
    }
    Ok(all)
}

/// The database's current time, as a strong read sees it: every transaction committed before the call is at or
/// before it.
pub(crate) async fn read_current_time(client: &DatabaseClient) -> Result<SpannerPosition> {
    let context = "reading the current time";
    let rows = query_rows(
        client,
        Statement::builder("SELECT CURRENT_TIMESTAMP()").build(),
        context,
    )
    .await?;
    let text = rows
        .first()
        .and_then(|row| row.raw_values().first())
        .and_then(Value::as_str)
        .ok_or_else(|| unexpected(context, "no timestamp"))?;
    text.parse()
}

pub(crate) fn unexpected(context: &str, message: impl Into<String>) -> Error {
    Error::Core(cdcx_core::Error::UnexpectedResult {
        query: context.to_owned(),
        message: message.into(),
    })
}

/// An identifier as GoogleSQL quotes it: in backticks, with backticks and backslashes escaped.
pub(crate) fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_the_database_resource_name() {
        assert!(check_database_name("projects/p/instances/i/databases/d").is_ok());
        assert!(check_database_name("projects/p/instances/i").is_err());
        assert!(check_database_name("projects//instances/i/databases/d").is_err());
    }

    #[test]
    fn rejects_an_emulator_variable_the_credentials_do_not_name() {
        let emulator = Credentials::Emulator {
            host: "localhost:9010".to_owned(),
        };

        assert!(check_emulator_variable(&Credentials::ApplicationDefault, None).is_ok());
        assert!(check_emulator_variable(&emulator, Some("localhost:9010")).is_ok());
        assert!(check_emulator_variable(&Credentials::ApplicationDefault, Some("localhost:9010")).is_err());
        assert!(check_emulator_variable(&emulator, Some("other:9010")).is_err());
    }

    #[test]
    fn never_prints_a_service_account_key() {
        let printed = format!("{:?}", Credentials::ServiceAccountKey("secret".to_owned()));

        assert!(!printed.contains("secret"), "{printed}");
    }

    #[test]
    fn quotes_identifiers_with_backticks() {
        assert_eq!(quote_identifier("a`b"), "`a\\`b`");
    }
}
