//! Storage-layer errors.

use object_store::path::Path;

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("no S3 source configured")]
    NotConfigured,

    #[error("S3 source is unreachable: {0}")]
    Unreachable(String),

    #[error("cluster '{0}' not found in the bucket")]
    ClusterNotFound(String),

    #[error("topic '{0}' not found")]
    TopicNotFound(String),

    #[error("consumer group '{0}' not found")]
    GroupNotFound(String),

    #[error("object not found: {0}")]
    NotFound(Path),

    #[error("failed to decode record batch: {0}")]
    Decode(String),

    #[error("failed to parse object {path}: {source}")]
    Parse {
        path: Path,
        #[source]
        source: serde_json::Error,
    },

    #[error(transparent)]
    ObjectStore(#[from] object_store::Error),

    /// The failure of a read several callers were waiting for.
    #[error(transparent)]
    Shared(std::sync::Arc<StorageError>),
}

impl StorageError {
    /// Maps an `object_store` error, turning a missing object into `NotFound`.
    pub fn from_object(err: object_store::Error, path: &Path) -> Self {
        match err {
            object_store::Error::NotFound { .. } => Self::NotFound(path.clone()),
            other => Self::ObjectStore(other),
        }
    }
}
