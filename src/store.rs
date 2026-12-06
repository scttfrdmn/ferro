//! The S3 operations sessions and workers use, behind a trait so the session
//! logic can be tested against an in-memory store.

use std::future::Future;

use aws_sdk_s3::Client as S3Client;

use crate::errors::{FerroError, Result};

/// The object store a session lives in: one bucket, keyed by S3 key.
pub(crate) trait ObjectStore: Clone + Send + Sync + 'static {
    /// Returns the object's bytes, or `None` if there is no object at `key`.
    fn get(&self, key: &str) -> impl Future<Output = Result<Option<Vec<u8>>>> + Send;

    /// Writes `body` at `key`, replacing any existing object.
    fn put(&self, key: &str, body: Vec<u8>) -> impl Future<Output = Result<()>> + Send;
}

/// An [`ObjectStore`] backed by one S3 bucket.
#[derive(Clone, Debug)]
pub(crate) struct S3Store {
    pub(crate) client: S3Client,
    pub(crate) bucket: String,
}

impl S3Store {
    pub(crate) fn new(client: S3Client, bucket: impl Into<String>) -> Self {
        S3Store {
            client,
            bucket: bucket.into(),
        }
    }
}

impl ObjectStore for S3Store {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let out = match self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
        {
            Ok(out) => out,
            Err(e) => {
                let not_found = e.as_service_error().is_some_and(|se| se.is_no_such_key())
                    || e.raw_response().map(|r| r.status().as_u16()) == Some(404);
                if not_found {
                    return Ok(None);
                }
                return Err(FerroError::Aws(format!(
                    "reading s3://{}/{key}: {e}",
                    self.bucket
                )));
            }
        };
        let bytes = out.body.collect().await.map_err(|e| {
            FerroError::Aws(format!("reading body of s3://{}/{key}: {e}", self.bucket))
        })?;
        Ok(Some(bytes.into_bytes().to_vec()))
    }

    async fn put(&self, key: &str, body: Vec<u8>) -> Result<()> {
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(aws_sdk_s3::primitives::ByteStream::from(body))
            .send()
            .await
            .map_err(|e| FerroError::Aws(format!("writing s3://{}/{key}: {e}", self.bucket)))?;
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod mem {
    //! An in-memory [`ObjectStore`] for tests.

    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use super::ObjectStore;
    use crate::errors::{FerroError, Result};

    #[derive(Clone, Default)]
    pub(crate) struct MemStore {
        objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
        /// Keys whose reads fail with an AWS error.
        failing: Arc<Mutex<Vec<String>>>,
    }

    impl MemStore {
        pub(crate) fn new() -> Self {
            Self::default()
        }

        pub(crate) fn insert(&self, key: &str, body: impl Into<Vec<u8>>) {
            self.objects
                .lock()
                .unwrap()
                .insert(key.to_string(), body.into());
        }

        pub(crate) fn text(&self, key: &str) -> Option<String> {
            self.objects
                .lock()
                .unwrap()
                .get(key)
                .map(|b| String::from_utf8_lossy(b).into_owned())
        }

        pub(crate) fn fail_reads_of(&self, key: &str) {
            self.failing.lock().unwrap().push(key.to_string());
        }
    }

    impl ObjectStore for MemStore {
        async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
            if self.failing.lock().unwrap().iter().any(|k| k == key) {
                return Err(FerroError::Aws(format!("reading {key}: injected failure")));
            }
            Ok(self.objects.lock().unwrap().get(key).cloned())
        }

        async fn put(&self, key: &str, body: Vec<u8>) -> Result<()> {
            self.insert(key, body);
            Ok(())
        }
    }
}
